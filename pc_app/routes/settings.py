from __future__ import annotations

import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
from fastapi import APIRouter, Request
from pydantic import BaseModel
from sqlmodel import Session, select

from pc_app.db import Dataset
from pc_app.pipeline.acquirers import resolve_builder_python
from pc_app.pipeline.batch_graph import get_staging_status
from pc_app.pipeline.doc_sync import DocSyncPublishError, render_and_publish, render_local_docs
from pc_app.scheduler import InvalidCronError
from shared.config import (
    DEFAULT_MAX_BATCH_BYTES,
    AppSettings,
    HttpClientFactory,
    MissingConfigError,
    ProxyConfig,
    ProxyConfigService,
)
from shared.errors import (
    OpenListGatewayProblem,
    ResourceNotFoundProblem,
    UpstreamProxyProblem,
    UpstreamTimeoutProblem,
    ValidationProblem,
)
from shared.openlist_client import StorageError

router = APIRouter(tags=["settings"])

DOC_FILES: dict[str, str] = {
    "manifest": "数据集清单.md",
    "downloads": "数据下载文档.md",
    "failures": "失败记录.md",
}
_DEFAULT_PROBE_URL = "https://api.openalex.org/works?per-page=1"


class ScheduleUpdateRequest(BaseModel):
    job_id: str
    cron: str


def _resolve_proxy_cfg(request: Request, session: Session) -> ProxyConfig | None:
    try:
        return ProxyConfigService(session).get_proxy()
    except MissingConfigError:
        return request.app.state.proxy_cfg


@router.get("/api/docs/{doc_type}")
def preview_doc_endpoint(doc_type: str, request: Request) -> dict[str, Any]:
    if doc_type not in DOC_FILES:
        raise ResourceNotFoundProblem(detail=f"不支持的文档类型: {doc_type}，仅支持 manifest / downloads / failures。")
    docs_dir: Path = request.app.state.workspace_dir / "docs"
    filename = DOC_FILES[doc_type]
    doc_path = docs_dir / filename
    with Session(request.app.state.engine) as session:
        if not doc_path.is_file():
            render_local_docs(session, docs_dir)
    content = doc_path.read_text(encoding="utf-8") if doc_path.is_file() else ""
    synced_at = datetime.fromtimestamp(doc_path.stat().st_mtime, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {
        "doc_type": doc_type,
        "filename": filename,
        "content_md": content,
        "synced_at": synced_at,
    }


@router.post("/api/sync/publish")
def publish_sync_endpoint(request: Request) -> dict[str, Any]:
    docs_dir: Path = request.app.state.workspace_dir / "docs"
    storage = getattr(request.app.state, "storage", None)
    remote_root = getattr(request.app.state, "openlist_root", "/ts_dataset_mirror")
    pipeline_logs = getattr(request.app.state, "pipeline_logs", None)

    def _log(level: str, msg: str) -> None:
        if pipeline_logs is not None:
            pipeline_logs.append(f"[{datetime.now().strftime('%H:%M:%S')}] [{level}] {msg}")

    with Session(request.app.state.engine) as session:
        try:
            if storage is not None:
                report = render_and_publish(session, storage, docs_dir, remote_root=remote_root)
                _log("OK", f"同步三文档至百度网盘 SVIP 成功（共 {len(report.uploaded_files)} 个文件）。")
                return {
                    "uploaded_files": report.uploaded_files,
                    "catalog_generated_at": report.catalog_generated_at,
                    "pending_doc_sync": report.pending_doc_sync,
                }
            rendered = render_local_docs(session, docs_dir)
            _log("OK", "本地权威清单与三份文档已重渲染（未挂载 OpenList 网关，仅本地更新）。")
            return {
                "uploaded_files": [
                    str(rendered.catalog_path),
                    str(rendered.manifest_path),
                    str(rendered.downloads_path),
                    str(rendered.failures_path),
                ],
                "catalog_generated_at": rendered.catalog.generated_at,
                "pending_doc_sync": False,
            }
        except (TimeoutError, httpx.TimeoutException) as exc:
            _log("ERROR", f"同步发布至百度网盘超时：{exc}")
            raise UpstreamTimeoutProblem(detail=f"同步发布至百度网盘超时: {exc}", retryable=True) from exc
        except (StorageError, DocSyncPublishError) as exc:
            _log("ERROR", f"同步发布至百度网盘失败：{exc}")
            raise OpenListGatewayProblem(detail=f"同步发布失败: {exc}") from exc


@router.get("/api/settings")
def get_settings_endpoint(request: Request) -> dict[str, Any]:
    app_cfg = AppSettings()
    with Session(request.app.state.engine) as session:
        proxy = _resolve_proxy_cfg(request, session)
    scheduler = getattr(request.app.state, "scheduler", None)
    return {
        "vpn_proxy_scheme": proxy.scheme if proxy else "http",
        "vpn_proxy_host": proxy.host if proxy else "127.0.0.1",
        "vpn_proxy_port": proxy.port if proxy else 7890,
        "vpn_proxy_enabled": proxy.enabled if proxy else False,
        "openlist_url": app_cfg.openlist_url,
        "openlist_root": getattr(request.app.state, "openlist_root", app_cfg.openlist_root),
        "staging_dir": str(request.app.state.staging_dir),
        "max_batch_bytes": DEFAULT_MAX_BATCH_BYTES,
        "builder_python": resolve_builder_python(),
        "llm_configured": request.app.state.ai_client is not None,
        "llm_base_url": getattr(request.app.state, "llm_base_url", app_cfg.llm_base_url),
        "llm_model": getattr(request.app.state, "llm_model", app_cfg.llm_model),
        "llm_use_proxy": getattr(request.app.state, "llm_use_proxy", app_cfg.llm_use_proxy),
        "scheduler_jobs": scheduler.get_jobs_status() if scheduler is not None else [],
    }


@router.put("/api/settings/proxy")
def update_proxy_endpoint(payload: ProxyConfig, request: Request) -> dict[str, Any]:
    with Session(request.app.state.engine) as session:
        saved = ProxyConfigService(session).save_proxy(payload)
    request.app.state.proxy_cfg = saved
    return saved.model_dump()


@router.post("/api/settings/proxy/test")
def test_proxy_endpoint(request: Request) -> dict[str, Any]:
    with Session(request.app.state.engine) as session:
        proxy = _resolve_proxy_cfg(request, session)
    probe_url = getattr(request.app.state, "proxy_probe_url", _DEFAULT_PROBE_URL)
    timeout_s = getattr(request.app.state, "proxy_probe_timeout", 5.0)
    client = HttpClientFactory.build_client("overseas", proxy_cfg=proxy, timeout=timeout_s)
    t0 = time.monotonic()
    try:
        resp = client.get(probe_url)
        latency_ms = int((time.monotonic() - t0) * 1000)
        return {
            "reachable": resp.status_code < 400,
            "status_code": resp.status_code,
            "latency_ms": latency_ms,
            "proxy_port": proxy.port if proxy else None,
        }
    except (httpx.TimeoutException, TimeoutError) as exc:
        raise UpstreamTimeoutProblem(
            detail=f"VPN 代理探活超时（端口 {proxy.port if proxy else '未配置'}）: {exc}",
            retryable=True,
            reachable=False,
            timed_out=True,
        ) from exc
    except httpx.HTTPError as exc:
        raise UpstreamProxyProblem(
            detail=f"VPN 代理连通失败: {exc}",
            reachable=False,
        ) from exc
    finally:
        client.close()


@router.put("/api/settings/schedule")
def update_schedule_endpoint(payload: ScheduleUpdateRequest, request: Request) -> dict[str, Any]:
    scheduler = getattr(request.app.state, "scheduler", None)
    if scheduler is None:
        raise ValidationProblem(detail="调度器未初始化")
    try:
        updated_cron = scheduler.reload_job_schedule(payload.job_id, payload.cron)
    except (InvalidCronError, ValueError) as exc:
        raise ValidationProblem(detail=str(exc), errors=[{"loc": ["body", "cron"], "msg": str(exc)}]) from exc
    return {"job_id": payload.job_id, "cron": updated_cron}


def collect_health_status(request: Request) -> dict[str, Any]:
    db_ok = True
    pending_count = 0
    staging_empty = True
    proxy: ProxyConfig | None = None

    try:
        with Session(request.app.state.engine) as session:
            pending_count = len(list(session.exec(select(Dataset).where(Dataset.status == "pending")).all()))
            proxy = _resolve_proxy_cfg(request, session)
            staging_empty = get_staging_status(request.app.state.staging_dir, db=session).is_empty
    except Exception:
        db_ok = False

    proxy_ok = bool(proxy is not None and proxy.enabled)
    proxy_probe_fn = getattr(request.app.state, "health_proxy_probe_fn", None)
    if proxy_probe_fn is not None:
        try:
            proxy_ok = bool(proxy_probe_fn(proxy))
        except Exception:
            proxy_ok = False

    storage = getattr(request.app.state, "storage", None)
    openlist_ok = False
    baidu_auth_ok = False
    if storage is not None:
        try:
            tok = storage.authenticate()
            openlist_ok = bool(tok)
            baidu_auth_ok = bool(tok)
        except Exception:
            openlist_ok = False
            baidu_auth_ok = False

    return {
        "db_ok": db_ok,
        "proxy_port": proxy.port if proxy else 7890,
        "proxy_enabled": proxy.enabled if proxy else False,
        "proxy_ok": proxy_ok,
        "openlist_ok": openlist_ok,
        "baidu_auth_ok": baidu_auth_ok,
        "pending_count": pending_count,
        "staging_empty": staging_empty,
    }


@router.get("/api/health")
def health_endpoint(request: Request) -> dict[str, Any]:
    return collect_health_status(request)
