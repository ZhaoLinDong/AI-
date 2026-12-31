from __future__ import annotations

import re
from pathlib import Path, PurePosixPath
from typing import Any

from fastapi import FastAPI, Header, Query, Request, Response
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from fastapi_problem.error import Problem
from pydantic import BaseModel, Field, field_validator

from lab_app.catalog_service import (
    CatalogCorruptError,
    CatalogLoadError,
    DatasetNotFoundError,
    LabCatalogService,
)
from lab_app.pull_service import (
    LabPullService,
    PullConflictError,
    PullIntegrityError,
    PullNotReadyError,
    PullTimeoutError,
    PullValidationError,
)
from shared.config import AppSettings
from shared.errors import (
    OpenListGatewayProblem,
    ResourceNotFoundProblem,
    UpstreamTimeoutProblem,
    ValidationProblem,
    register_problem_handlers,
)
from shared.openlist_client import OpenListClient, StorageAdapter

LAB_DEFAULT_HOST = "127.0.0.1"
LAB_DEFAULT_PORT = 8100
SHARED_STATIC_DIR = Path(__file__).resolve().parents[1] / "shared" / "static"
LAB_TEMPLATES_DIR = Path(__file__).resolve().parent / "templates"
_RANGE_RE = re.compile(r"^bytes=(\d*)-(\d*)$")


class DiffRequest(BaseModel):
    local_dataset_names: list[str] = Field(default_factory=list)
    refresh: bool = False


class PullRequest(BaseModel):
    target_dir: str = Field(..., min_length=1)
    overwrite: bool = False
    verify_sha256: bool = True

    @field_validator("target_dir")
    @classmethod
    def require_non_blank_dir(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("target_dir 不能为空白")
        return cleaned


def assert_loopback_host(host: str) -> str:
    cleaned = host.strip().lower()
    if cleaned not in ("127.0.0.1", "localhost", "::1"):
        raise ValueError(f"安全门禁拒绝公网绑定：实验室服务仅允许绑定 127.0.0.1 / loopback，当前为 {host!r}")
    return cleaned


def create_lab_app(
    *,
    storage: StorageAdapter | None = None,
    cache_dir: Path | None = None,
    ttl_seconds: float = 60.0,
    retry_wait_seconds: float = 0.2,
) -> FastAPI:
    settings = AppSettings()
    resolved_storage: StorageAdapter = storage or OpenListClient(
        base_url=settings.openlist_url,
        username=settings.openlist_username,
        password=settings.openlist_password,
    )
    resolved_cache_dir = cache_dir or (settings.workspace_dir / "lab_cache")
    resolved_cache_dir.mkdir(parents=True, exist_ok=True)
    catalog_svc = LabCatalogService(
        resolved_storage,
        resolved_cache_dir / "catalog.json",
        remote_catalog_path=f"{settings.openlist_root.rstrip('/')}/catalog.json",
        ttl_seconds=ttl_seconds,
        retry_wait_seconds=retry_wait_seconds,
    )
    pull_svc = LabPullService(resolved_storage, retry_wait_seconds=retry_wait_seconds)
    templates = Jinja2Templates(directory=str(LAB_TEMPLATES_DIR))

    app = FastAPI(
        title="TS-MIRROR Lab Read-Only Dataset Mirror API",
        description="实验室端免翻墙只读数据集接口大全（直连本地 OpenList 百度网盘 SVIP，作者本机关机仍可 7×24h 使用）。",
        version="0.1.0",
    )
    register_problem_handlers(app)
    if SHARED_STATIC_DIR.is_dir():
        app.mount("/static", StaticFiles(directory=str(SHARED_STATIC_DIR)), name="static")

    app.state.storage = resolved_storage
    app.state.catalog_service = catalog_svc
    app.state.pull_service = pull_svc
    app.state.cache_dir = resolved_cache_dir

    def _safe_catalog_call(fn: Any) -> Any:
        try:
            return fn()
        except DatasetNotFoundError as exc:
            raise ResourceNotFoundProblem(detail=str(exc)) from exc
        except (CatalogCorruptError, CatalogLoadError) as exc:
            raise OpenListGatewayProblem(detail=str(exc)) from exc
        except TimeoutError as exc:
            raise UpstreamTimeoutProblem(detail=str(exc), retryable=True) from exc

    @app.get("/", response_class=HTMLResponse)
    def lab_home_page(request: Request) -> HTMLResponse:
        openlist_ok = False
        try:
            openlist_ok = bool(request.app.state.storage.authenticate())
        except Exception:
            openlist_ok = False

        datasets: list[Any] = []
        degraded_reason = ""
        try:
            snap, datasets = request.app.state.catalog_service.list_datasets(status="downloaded", force_refresh=False)
            degraded_reason = snap.degraded_reason
        except Exception as exc:
            degraded_reason = f"清单暂不可用：{exc}"

        return templates.TemplateResponse(
            request,
            "index.html",
            {
                "openlist_ok": openlist_ok,
                "datasets": datasets,
                "degraded_reason": degraded_reason,
            },
        )

    @app.get("/api/health")
    def lab_health(request: Request) -> dict[str, Any]:
        svc: LabCatalogService = request.app.state.catalog_service
        openlist_ok = False
        try:
            openlist_ok = bool(request.app.state.storage.authenticate())
        except Exception:
            openlist_ok = False
        try:
            snap, downloaded = svc.list_datasets(status="downloaded", force_refresh=False)
            return {
                "openlist_connected": openlist_ok,
                "catalog_generated_at": snap.catalog.generated_at,
                "catalog_cached_at": snap.cached_at,
                "downloaded_datasets_count": len(downloaded),
                "degraded_from_cache": snap.degraded_from_cache,
                "degraded_reason": snap.degraded_reason,
            }
        except Exception as exc:
            return {
                "openlist_connected": openlist_ok,
                "catalog_generated_at": "",
                "catalog_cached_at": "",
                "downloaded_datasets_count": 0,
                "degraded_from_cache": False,
                "degraded_reason": str(exc),
            }

    @app.get("/api/datasets")
    def lab_list_datasets(
        request: Request,
        status: str = Query(default="downloaded"),
        refresh: bool = Query(default=False),
    ) -> dict[str, Any]:
        svc: LabCatalogService = request.app.state.catalog_service
        snap, items = _safe_catalog_call(lambda: svc.list_datasets(status=status, force_refresh=refresh))
        return {
            "generated_at": snap.catalog.generated_at,
            "total": len(items),
            "degraded_from_cache": snap.degraded_from_cache,
            "degraded_reason": snap.degraded_reason,
            "items": [d.model_dump() for d in items],
        }

    @app.post("/api/datasets/diff")
    def lab_diff_datasets(payload: DiffRequest, request: Request) -> dict[str, Any]:
        svc: LabCatalogService = request.app.state.catalog_service
        res = _safe_catalog_call(
            lambda: svc.diff_local(payload.local_dataset_names, force_refresh=payload.refresh)
        )
        return res.model_dump()

    @app.get("/api/datasets/search")
    def lab_search_datasets(
        request: Request,
        q: str = Query(default=""),
        domain: str | None = Query(default=None),
        exact_first: bool = Query(default=True),
        refresh: bool = Query(default=False),
    ) -> dict[str, Any]:
        svc: LabCatalogService = request.app.state.catalog_service
        res = _safe_catalog_call(
            lambda: svc.search(q, domain=domain, exact_first=exact_first, force_refresh=refresh)
        )
        return res.model_dump()

    @app.get("/api/datasets/{name_or_id}")
    def lab_get_dataset(name_or_id: str, request: Request) -> dict[str, Any]:
        svc: LabCatalogService = request.app.state.catalog_service
        ds = _safe_catalog_call(lambda: svc.resolve_dataset(name_or_id))
        return ds.model_dump()

    @app.post("/api/datasets/{name_or_id}/pull")
    def lab_pull_dataset(name_or_id: str, payload: PullRequest, request: Request) -> dict[str, Any]:
        svc: LabCatalogService = request.app.state.catalog_service
        pull: LabPullService = request.app.state.pull_service
        ds = _safe_catalog_call(lambda: svc.resolve_dataset(name_or_id))
        try:
            result = pull.pull_to_local(
                ds,
                Path(payload.target_dir),
                overwrite=payload.overwrite,
                verify_sha256=payload.verify_sha256,
            )
            return result.model_dump()
        except PullValidationError as exc:
            raise ValidationProblem(detail=str(exc)) from exc
        except (PullNotReadyError, PullConflictError) as exc:
            raise Problem(
                status=409,
                title="Pull Conflict",
                type_="urn:ts-mirror:problem:pull-conflict",
                detail=str(exc),
            ) from exc
        except PullIntegrityError as exc:
            raise OpenListGatewayProblem(detail=str(exc)) from exc
        except PullTimeoutError as exc:
            raise UpstreamTimeoutProblem(detail=str(exc), retryable=True) from exc

    @app.get("/api/datasets/{name_or_id}/download")
    def lab_stream_download_dataset(
        name_or_id: str,
        request: Request,
        range_header: str | None = Header(default=None, alias="Range"),
    ) -> Response:
        svc: LabCatalogService = request.app.state.catalog_service
        pull: LabPullService = request.app.state.pull_service
        ds = _safe_catalog_call(lambda: svc.resolve_dataset(name_or_id))
        stream_cache_dir = request.app.state.cache_dir / "downloads" / ds.slug
        try:
            res = pull.pull_to_local(ds, stream_cache_dir, overwrite=False, verify_sha256=True)
        except (PullNotReadyError, PullConflictError) as exc:
            raise Problem(
                status=409,
                title="Dataset Not Downloadable",
                type_="urn:ts-mirror:problem:dataset-not-ready",
                detail=str(exc),
            ) from exc
        except PullIntegrityError as exc:
            raise OpenListGatewayProblem(detail=str(exc)) from exc
        except PullTimeoutError as exc:
            raise UpstreamTimeoutProblem(detail=str(exc), retryable=True) from exc

        local_file = Path(res.saved_path)
        total = local_file.stat().st_size
        filename = PurePosixPath(ds.mirror_path).name or local_file.name
        base_headers = {
            "Accept-Ranges": "bytes",
            "Content-Disposition": f'attachment; filename="{filename}"',
        }

        def _iter_file_range(path: Path, offset: int, length: int, chunk_size: int = 262144):
            with path.open("rb") as fh:
                fh.seek(offset)
                remaining = length
                while remaining > 0:
                    buf = fh.read(min(chunk_size, remaining))
                    if not buf:
                        break
                    remaining -= len(buf)
                    yield buf

        if range_header:
            m = _RANGE_RE.match(range_header.strip())
            if m:
                start = int(m.group(1)) if m.group(1) else 0
                end = int(m.group(2)) if m.group(2) else total - 1
                end = min(end, total - 1)
                if 0 <= start <= end < total:
                    part_len = end - start + 1
                    return StreamingResponse(
                        _iter_file_range(local_file, start, part_len),
                        status_code=206,
                        media_type="application/octet-stream",
                        headers={
                            **base_headers,
                            "Content-Range": f"bytes {start}-{end}/{total}",
                            "Content-Length": str(part_len),
                        },
                    )

        return StreamingResponse(
            _iter_file_range(local_file, 0, total),
            status_code=200,
            media_type="application/octet-stream",
            headers={**base_headers, "Content-Length": str(total)},
        )

    return app
