from __future__ import annotations

import json
import math
import uuid
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any

import httpx
from fastapi import APIRouter, BackgroundTasks, Body, File, Form, Query, Request, UploadFile
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.templating import Jinja2Templates
from fastapi_problem.error import Problem
from markdown_it import MarkdownIt
from pydantic import BaseModel, ValidationError
from sqlmodel import Session, select

from pc_app.db import BatchItem, BatchJob, Dataset, DatasetAlias, FailureLog, Paper, SyncCursor
from pc_app.pipeline.ai_extractor import (
    AIServiceTimeoutError,
    AIValidationError,
    extract_datasets_from_section,
)
from pc_app.pipeline.batch_graph import build_batch_graph, export_graph_dag_json, get_staging_status
from pc_app.pipeline.dedup import filter_and_register_candidates
from pc_app.pipeline.doc_sync import render_local_docs
from pc_app.pipeline.paper_fetcher import PaperMetaDTO
from pc_app.pipeline.pdf_processor import InvalidPdfError, extract_sections, verify_pdf_file
from pc_app.routes.batches import enqueue_single_dataset_batch
from pc_app.routes.datasets import (
    _find_duplicate_dataset,
    _insert_aliases,
    _unique_slug,
    build_dataset_dto,
    query_datasets,
)
from pc_app.routes.papers import create_pipeline_state
from pc_app.routes.settings import (
    DOC_FILES,
    _DEFAULT_PROBE_URL,
    _resolve_proxy_cfg,
    collect_health_status,
    get_settings_endpoint,
)
from shared.config import DEFAULT_MAX_BATCH_BYTES, HttpClientFactory, ProxyConfig, ProxyConfigService
from shared.errors import ResourceNotFoundProblem
from shared.normalizer import normalize_name
from shared.openlist_client import StorageError
from shared.schemas import STANDARD_TS_DOMAINS

TEMPLATES_DIR = Path(__file__).resolve().parents[1] / "web" / "templates"
templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
_SAFE_MD = MarkdownIt("commonmark", {"html": False}).enable("table")

router = APIRouter(tags=["pages"])


@router.get("/", response_class=HTMLResponse)
def home_page(
    request: Request,
    q: str = Query(default=""),
    domain: str | None = Query(default=None),
    status: str | None = Query(default=None),
    branch: str | None = Query(default=None),
    sort: str = Query(default="updated_desc"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=12, ge=1, le=50),
) -> HTMLResponse:
    with Session(request.app.state.engine) as session:
        items, total = query_datasets(
            session, q=q, status=status, domain=domain, branch=branch, sort=sort, page=page, page_size=page_size
        )
    health = collect_health_status(request)
    total_pages = max(1, math.ceil(total / page_size))
    return templates.TemplateResponse(
        request,
        "index.html",
        {
            "active_nav": "explorer",
            "domains": STANDARD_TS_DOMAINS,
            "items": items,
            "total": total,
            "page": page,
            "page_size": page_size,
            "total_pages": total_pages,
            "q": q,
            "domain": domain,
            "status": status,
            "branch": branch,
            "sort": sort,
            "health": health,
        },
    )


@router.get("/partials/datasets-table", response_class=HTMLResponse)
def datasets_table_partial(
    request: Request,
    q: str = Query(default=""),
    domain: str | None = Query(default=None),
    status: str | None = Query(default=None),
    branch: str | None = Query(default=None),
    sort: str = Query(default="updated_desc"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=12, ge=1, le=50),
) -> HTMLResponse:
    with Session(request.app.state.engine) as session:
        items, total = query_datasets(
            session, q=q, status=status, domain=domain, branch=branch, sort=sort, page=page, page_size=page_size
        )
    total_pages = max(1, math.ceil(total / page_size))
    return templates.TemplateResponse(
        request,
        "partials/dataset_cards.html",
        {
            "items": items,
            "total": total,
            "page": page,
            "page_size": page_size,
            "total_pages": total_pages,
            "q": q,
            "domain": domain,
            "status": status,
            "branch": branch,
            "sort": sort,
        },
    )


@router.get("/partials/status-badges", response_class=HTMLResponse)
def status_badges_partial(request: Request) -> HTMLResponse:
    health: dict[str, Any] = collect_health_status(request)
    return templates.TemplateResponse(
        request,
        "partials/telemetry_strip.html",
        {"health": health},
    )


def _render_safe_markdown(text: str) -> str:
    cleaned = text.strip()
    if not cleaned:
        return ""
    return _SAFE_MD.render(cleaned)


@router.get("/datasets/{slug}", response_class=HTMLResponse)
def dataset_detail_page(slug: str, request: Request) -> HTMLResponse:
    with Session(request.app.state.engine) as session:
        ds = session.exec(select(Dataset).where(Dataset.slug == slug)).first()
        if ds is None:
            raise ResourceNotFoundProblem(detail=f"数据集不存在: slug={slug}")
        dto = build_dataset_dto(session, ds)
    health = collect_health_status(request)
    return templates.TemplateResponse(
        request,
        "dataset_detail.html",
        {
            "active_nav": "explorer",
            "ds": dto,
            "summary_html": _render_safe_markdown(dto.summary),
            "domains": STANDARD_TS_DOMAINS,
            "health": health,
        },
    )


@router.get("/partials/datasets/{slug}/tab/{name}", response_class=HTMLResponse)
def dataset_detail_tab_partial(slug: str, name: str, request: Request) -> HTMLResponse:
    allowed_tabs = {"intro", "files", "logs", "lab_code"}
    if name not in allowed_tabs:
        raise ResourceNotFoundProblem(detail=f"不支持的数据集详情子标签: {name}")

    with Session(request.app.state.engine) as session:
        ds = session.exec(select(Dataset).where(Dataset.slug == slug)).first()
        if ds is None:
            raise ResourceNotFoundProblem(detail=f"数据集不存在: slug={slug}")
        dto = build_dataset_dto(session, ds)
        ctx: dict[str, Any] = {"ds": dto}
        if name == "intro":
            ctx["summary_html"] = _render_safe_markdown(dto.summary)
        elif name == "logs":
            ctx["batch_items"] = list(
                session.exec(select(BatchItem).where(BatchItem.dataset_id == dto.dataset_id).order_by(BatchItem.item_id.desc())).all()
            )
            ctx["failure_logs"] = list(
                session.exec(select(FailureLog).where(FailureLog.dataset_id == dto.dataset_id).order_by(FailureLog.failed_at.desc())).all()
            )
        elif name == "files":
            remote_files: list[Any] = []
            files_error = ""
            storage = getattr(request.app.state, "storage", None)
            if storage is not None and dto.mirror_path.strip():
                parent_dir = str(PurePosixPath(dto.mirror_path).parent)
                try:
                    remote_files = storage.list_dir(parent_dir)
                except (TimeoutError, httpx.TimeoutException):
                    files_error = "网盘查询超时，点击重试。"
                except StorageError as exc:
                    files_error = f"网盘目录查询失败，点击重试（{exc}）。"
            ctx["remote_files"] = remote_files
            ctx["files_error"] = files_error

    return templates.TemplateResponse(request, f"partials/detail_tabs/{name}.html", ctx)


@router.get("/intake", response_class=HTMLResponse)
def intake_page(request: Request) -> HTMLResponse:
    with Session(request.app.state.engine) as session:
        canonical_count = len(list(session.exec(select(Dataset)).all()))
        alias_count = len(list(session.exec(select(DatasetAlias)).all()))
        pending_count = len(list(session.exec(select(Dataset).where(Dataset.status == "pending")).all()))
    health = collect_health_status(request)
    return templates.TemplateResponse(
        request,
        "intake.html",
        {
            "active_nav": "intake",
            "canonical_count": canonical_count,
            "alias_count": alias_count,
            "pending_count": pending_count,
            "domains": STANDARD_TS_DOMAINS,
            "health": health,
            "preview_items": [],
            "json_preview": "",
            "conflict": None,
            "error": None,
            "notice": "",
        },
    )


@router.get("/partials/intake/preview", response_class=HTMLResponse)
def intake_preview_partial(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(
        request,
        "partials/intake_preview.html",
        {"preview_items": [], "json_preview": "", "conflict": None, "error": None, "notice": ""},
    )


def _render_intake_preview(
    request: Request,
    *,
    preview_items: list[dict[str, Any]] | None = None,
    json_preview: str = "",
    conflict: dict[str, Any] | None = None,
    error: dict[str, Any] | None = None,
    notice: str = "",
) -> HTMLResponse:
    return templates.TemplateResponse(
        request,
        "partials/intake_preview.html",
        {
            "preview_items": preview_items or [],
            "json_preview": json_preview,
            "conflict": conflict,
            "error": error,
            "notice": notice,
        },
    )


@router.post("/partials/intake/pdf", response_class=HTMLResponse)
async def intake_pdf_partial(
    request: Request,
    file: UploadFile = File(...),
    title: str = Form(default=""),
    venue: str = Form(default="ManualUpload"),
    year: int = Form(default=2025),
) -> HTMLResponse:
    raw_dir: Path = request.app.state.workspace_dir / "raw_pdfs"
    raw_dir.mkdir(parents=True, exist_ok=True)
    paper_id = f"manual_{datetime.now(timezone.utc).strftime('%Y%m%d')}_{uuid.uuid4().hex[:8]}"
    part_path = raw_dir / f"{paper_id}.pdf.part"
    final_path = raw_dir / f"{paper_id}.pdf"

    raw_bytes = await file.read()
    part_path.write_bytes(raw_bytes)
    try:
        verify_pdf_file(part_path)
        part_path.replace(final_path)
    except InvalidPdfError as exc:
        if part_path.exists():
            part_path.unlink()
        return _render_intake_preview(
            request,
            error={"code": "400 Invalid PDF", "title": "无效 PDF 文件", "detail": str(exc), "retryable": False},
        )

    resolved_title = title.strip() or Path(file.filename or paper_id).stem
    norm_title = f"{normalize_name(resolved_title) or paper_id}_{paper_id[-6:]}"
    paper_dto = PaperMetaDTO(
        paper_id=paper_id,
        source_key="manual_upload",
        title=resolved_title,
        normalized_title=norm_title,
        venue=venue.strip() or "ManualUpload",
        year=year,
        pdf_url=str(final_path),
    )

    bundle = extract_sections(final_path, paper_dto)
    if bundle.extraction_mode in ("unreadable_scanned", "no_dataset_signal"):
        return _render_intake_preview(
            request,
            notice="已完成 PDF 解析，但正文未提取到数据集相关章节或线索（零入库）。",
        )

    ai_client = request.app.state.ai_client
    if ai_client is None:
        return _render_intake_preview(
            request,
            error={"code": "422 Config Missing", "title": "未配置大模型客户端", "detail": "请先在系统设置配置 LLM API。", "retryable": False},
        )

    try:
        extraction = extract_datasets_from_section(
            bundle, ai_client, retry_wait_seconds=request.app.state.retry_wait_seconds
        )
    except AIValidationError as exc:
        return _render_intake_preview(
            request,
            error={"code": "422 Validation Error", "title": "AI 固定 JSON 校验失败", "detail": str(exc), "retryable": True},
        )
    except AIServiceTimeoutError as exc:
        return _render_intake_preview(
            request,
            error={"code": "504 Upstream Timeout", "title": "大模型提取超时", "detail": f"{exc}，请点击重试。", "retryable": True},
        )

    if not extraction.has_dataset or not extraction.datasets:
        return _render_intake_preview(
            request,
            notice="已完成独立 AI 分析，该论文未提取到数据集条目。",
            json_preview=extraction.model_dump_json(indent=2),
        )

    with Session(request.app.state.engine) as session:
        if session.get(SyncCursor, "manual_upload") is None:
            session.add(SyncCursor(source_key="manual_upload", source_name="手动上传 PDF", source_type="import"))
            session.flush()
        session.add(
            Paper(
                paper_id=paper_dto.paper_id,
                source_key="manual_upload",
                title=paper_dto.title,
                normalized_title=paper_dto.normalized_title,
                venue=paper_dto.venue,
                year=paper_dto.year,
                pdf_url=paper_dto.pdf_url,
                status="extracted",
            )
        )
        session.commit()
        dedup = filter_and_register_candidates(
            extraction, session, local_docs_dir=request.app.state.workspace_dir / "docs"
        )
        preview_rows: list[dict[str, Any]] = []
        for det in dedup.details:
            target_id = det.dataset_id if det.dataset_id is not None else det.existing_dataset_id
            ds_obj = session.get(Dataset, target_id) if target_id is not None else None
            preview_rows.append(
                {
                    "name": det.name,
                    "action": "inserted" if det.dedup_status == "inserted_pending" else "skipped",
                    "slug": ds_obj.slug if ds_obj is not None else "",
                    "note": det.conflict_note or det.dedup_status,
                }
            )

    return _render_intake_preview(
        request,
        preview_items=preview_rows,
        json_preview=extraction.model_dump_json(indent=2),
        notice=f"PDF 挖掘完成：新增 {len(dedup.inserted_dataset_ids)} 条，跳过重复 {len(dedup.skipped_existing_names)} 条（待下载队列 {dedup.pending_total} 份）。",
    )


@router.post("/partials/intake/from-url", response_class=HTMLResponse)
def intake_from_url_partial(
    request: Request,
    background_tasks: BackgroundTasks,
    name: str = Form(default=""),
    source_url: str = Form(default=""),
    acquisition_type: str = Form(default="direct_download"),
    aliases: str = Form(default=""),
    run_immediately: str = Form(default=""),
) -> HTMLResponse:
    clean_name = name.strip()
    clean_url = source_url.strip()
    if not clean_name or not clean_url:
        return _render_intake_preview(
            request,
            error={"code": "422 缺失必填字段", "title": "提交信息缺失", "detail": "数据集名称与原始链接均为必填项，不会擅自补全入库。", "retryable": False},
        )
    if acquisition_type not in ("direct_download", "code_build"):
        acquisition_type = "direct_download"

    alias_list = [a.strip() for a in aliases.split(",") if a.strip()]
    norm_name = normalize_name(clean_name)
    batch_id: str | None = None
    want_now = run_immediately.strip().lower() in ("true", "1", "on", "yes")
    with Session(request.app.state.engine) as session:
        dup = _find_duplicate_dataset(session, clean_name, alias_list)
        if dup is not None:
            return _render_intake_preview(
                request,
                conflict={
                    "existing_dataset_id": dup.dataset_id,
                    "existing_name": dup.name,
                    "existing_slug": dup.slug,
                    "detail": f"提交的 '{clean_name}' 与已有主干 '{dup.name}' (ID={dup.dataset_id}) 命中归一化重名/别名冲突，禁止重复建档。",
                },
            )
        ds = Dataset(
            slug=_unique_slug(session, clean_name),
            name=clean_name,
            normalized_name=norm_name,
            acquisition_type=acquisition_type,
            access_url=clean_url,
            access_method="Git 仓库代码构建" if acquisition_type == "code_build" else "按链接直接下载",
            status="pending",
        )
        session.add(ds)
        session.flush()
        assert ds.dataset_id is not None
        _insert_aliases(session, ds.dataset_id, norm_name, alias_list)
        session.commit()
        session.refresh(ds)
        render_local_docs(session, request.app.state.workspace_dir / "docs")
        if want_now:
            batch_id = enqueue_single_dataset_batch(session, background_tasks, request, ds.dataset_id)
        dto = build_dataset_dto(session, ds)

    extra = f"，已立即启动单点批次 {batch_id}" if batch_id else ("（暂存非空或已有运行中批次，已入待下载队列）" if want_now else "")
    return _render_intake_preview(
        request,
        preview_items=[{"name": dto.name, "action": "inserted", "slug": dto.slug, "note": acquisition_type}],
        json_preview=json.dumps(dto.model_dump(), ensure_ascii=False, indent=2),
        notice=f"已通过代码判重并登记数据集 '{dto.name}'（分支：{acquisition_type}）{extra}。",
    )


@router.post("/partials/intake/manual", response_class=HTMLResponse)
def intake_manual_partial(
    request: Request,
    name: str = Form(default=""),
    acquisition_type: str = Form(default="manual_or_unknown"),
    access_url: str = Form(default=""),
    access_method: str = Form(default=""),
    domain: str = Form(default="待补全"),
) -> HTMLResponse:
    clean_name = name.strip()
    clean_method = access_method.strip()
    if not clean_name or not clean_method:
        return _render_intake_preview(
            request,
            error={"code": "422 缺失必填字段", "title": "提交信息缺失", "detail": "人工登记须填写数据集名称与获取方式说明。", "retryable": False},
        )
    if acquisition_type not in ("direct_download", "code_build", "manual_or_unknown"):
        acquisition_type = "manual_or_unknown"
    norm_name = normalize_name(clean_name)
    with Session(request.app.state.engine) as session:
        dup = _find_duplicate_dataset(session, clean_name, [])
        if dup is not None:
            return _render_intake_preview(
                request,
                conflict={
                    "existing_dataset_id": dup.dataset_id,
                    "existing_name": dup.name,
                    "existing_slug": dup.slug,
                    "detail": f"数据集 '{clean_name}' 与已有主干 '{dup.name}' (ID={dup.dataset_id}) 冲突。",
                },
            )
        ds = Dataset(
            slug=_unique_slug(session, clean_name),
            name=clean_name,
            normalized_name=norm_name,
            acquisition_type=acquisition_type,
            access_url=access_url.strip(),
            access_method=clean_method,
            status="pending",
            domain=domain.strip() or "待补全",
        )
        session.add(ds)
        session.commit()
        session.refresh(ds)
        render_local_docs(session, request.app.state.workspace_dir / "docs")
        dto = build_dataset_dto(session, ds)

    return _render_intake_preview(
        request,
        preview_items=[{"name": dto.name, "action": "inserted", "slug": dto.slug, "note": dto.access_method}],
        json_preview=json.dumps(dto.model_dump(), ensure_ascii=False, indent=2),
        notice=f"人工登记成功：'{dto.name}' 已纳入权威清单。",
    )


@router.get("/pipeline", response_class=HTMLResponse)
def pipeline_page(request: Request) -> HTMLResponse:
    dag_data = export_graph_dag_json(build_batch_graph())
    with Session(request.app.state.engine) as session:
        all_pending = list(session.exec(select(Dataset).where(Dataset.status == "pending")).all())
        pending_count = len(all_pending)
        actionable_pending_count = sum(1 for d in all_pending if (d.access_url or "").strip())
        missing_url_pending_count = pending_count - actionable_pending_count
        fetched_papers_count = len(list(session.exec(select(Paper).where(Paper.status == "fetched")).all()))
        staging = get_staging_status(request.app.state.staging_dir, db=session)
        latest_batch = session.exec(select(BatchJob).order_by(BatchJob.created_at.desc())).first()
        latest_items: list[dict[str, Any]] = []
        initial_log_ctx: dict[str, Any] | None = None
        if latest_batch is not None:
            ds_names = {d.dataset_id: d.name for d in session.exec(select(Dataset)).all()}
            rows = list(
                session.exec(
                    select(BatchItem).where(BatchItem.batch_id == latest_batch.batch_id).order_by(BatchItem.item_id)
                ).all()
            )
            for it in rows:
                latest_items.append(
                    {
                        "item_id": it.item_id,
                        "batch_id": it.batch_id,
                        "dataset_id": it.dataset_id,
                        "dataset_name": ds_names.get(it.dataset_id, f"DS-{it.dataset_id}"),
                        "branch_type": it.branch_type,
                        "checkpoint_ok": it.checkpoint_ok,
                        "retry_count": it.retry_count,
                        "executed_at": it.executed_at,
                    }
                )
            if rows:
                first_fail = next((r for r in rows if not r.checkpoint_ok), rows[0])
                logs = list(
                    session.exec(select(FailureLog).where(FailureLog.item_id == first_fail.item_id)).all()
                )
                initial_log_ctx = {
                    "item": first_fail,
                    "dataset_name": ds_names.get(first_fail.dataset_id, f"DS-{first_fail.dataset_id}"),
                    "failure_logs": logs,
                }

    health = collect_health_status(request)
    staging_used_gb = round(staging.total_bytes / (1024**3), 2)
    max_batch_gb = round(DEFAULT_MAX_BATCH_BYTES / (1024**3), 2)
    capacity_pct = min(round(staging.total_bytes * 100.0 / DEFAULT_MAX_BATCH_BYTES, 1), 100.0)
    return templates.TemplateResponse(
        request,
        "pipeline.html",
        {
            "active_nav": "pipeline",
            "dag_data": dag_data,
            "graph_json_str": json.dumps(dag_data, ensure_ascii=False),
            "pending_count": pending_count,
            "actionable_pending_count": actionable_pending_count,
            "missing_url_pending_count": missing_url_pending_count,
            "fetched_papers_count": fetched_papers_count,
            "staging": staging,
            "staging_used_gb": staging_used_gb,
            "max_batch_gb": max_batch_gb,
            "max_batch_bytes": DEFAULT_MAX_BATCH_BYTES,
            "capacity_pct": capacity_pct,
            "latest_batch": latest_batch,
            "latest_items": latest_items,
            "initial_log_ctx": initial_log_ctx,
            "live_logs": list(getattr(request.app.state, "pipeline_logs", [])),
            "pipeline_state": getattr(request.app.state, "pipeline_state", create_pipeline_state()),
            "health": health,
        },
    )


class ClearStalePipelineRequest(BaseModel):
    clear_fetched_papers: bool = False
    reset_cursors: bool = True
    clear_batch_history: bool = False


@router.get("/api/pipeline/state")
def pipeline_live_state(request: Request) -> dict[str, Any]:
    state = getattr(request.app.state, "pipeline_state", create_pipeline_state())
    with Session(request.app.state.engine) as session:
        all_pending = list(session.exec(select(Dataset).where(Dataset.status == "pending")).all())
        pending_count = len(all_pending)
        actionable_pending_count = sum(1 for d in all_pending if (d.access_url or "").strip())
        missing_url_pending_count = pending_count - actionable_pending_count
        fetched_papers_count = len(list(session.exec(select(Paper).where(Paper.status == "fetched")).all()))
        staging = get_staging_status(request.app.state.staging_dir, db=session)
        latest_batch = session.exec(select(BatchJob).order_by(BatchJob.created_at.desc())).first()
        items = session.exec(select(BatchItem).where(BatchItem.batch_id == latest_batch.batch_id)).all() if latest_batch else []
    return {
        "items": [{"item_id": it.item_id, "checkpoint_ok": it.checkpoint_ok,
                   "failed": it.executed_at is not None and not it.checkpoint_ok,
                   "retained": bool(it.staged_artifact)} for it in items],
        "staging_can_start": staging.can_start,
        "running": bool(state.get("running", False)),
        "active_stage": state.get("active_stage"),
        "completed_stages": list(state.get("completed_stages") or []),
        "failed_stages": list(state.get("failed_stages") or []),
        "current_detail": str(state.get("current_detail") or ""),
        "updated_at": str(state.get("updated_at") or ""),
        "pending_count": pending_count,
        "actionable_pending_count": actionable_pending_count,
        "missing_url_pending_count": missing_url_pending_count,
        "fetched_papers_count": fetched_papers_count,
        "staging_empty": staging.is_empty,
        "staging_used_bytes": staging.total_bytes,
        "max_batch_bytes": DEFAULT_MAX_BATCH_BYTES,
        "download_progress": state.get("download_progress"),
        "latest_batch_status": latest_batch.status if latest_batch is not None else "空闲等待",
        "llm_configured": request.app.state.ai_client is not None,
    }


@router.post("/api/pipeline/clear-stale")
def clear_stale_pipeline(
    request: Request,
    payload: ClearStalePipelineRequest | None = Body(default=None),
) -> dict[str, Any]:
    clear_papers = bool(payload.clear_fetched_papers) if payload is not None else False
    reset_cursors = bool(payload.reset_cursors) if payload is not None else True
    clear_history = bool(payload.clear_batch_history) if payload is not None else False
    removed_batches = 0
    cleared_papers = 0
    reset_cursor_count = 0
    restored_failed_datasets = 0

    with Session(request.app.state.engine) as session:
        if (request.app.state.pipeline_state.get("running")
                or session.exec(select(BatchJob).where(BatchJob.status == "running")).first() is not None):
            raise Problem(
                status=409,
                title="Pipeline Running",
                type_="urn:ts-mirror:problem:pipeline-running",
                detail="流水线正在执行，不能删除批次记录或重置进度。请等待本轮结束。",
            )
        if clear_history:
            target_batches = list(session.exec(select(BatchJob)).all())
        else:
            target_batches = list(session.exec(select(BatchJob).where(BatchJob.status == "planning")).all())
        for job in target_batches:
            for item in session.exec(select(BatchItem).where(BatchItem.batch_id == job.batch_id)).all():
                for fl in session.exec(select(FailureLog).where(FailureLog.item_id == item.item_id)).all():
                    session.delete(fl)
                session.delete(item)
            session.delete(job)
            removed_batches += 1

        if removed_batches > 0:
            session.flush()
            remaining_failed_ds_ids = {
                fl.dataset_id for fl in session.exec(select(FailureLog).where(FailureLog.resolved == False)).all()  # noqa: E712
            }
            for ds in session.exec(select(Dataset).where(Dataset.status == "failed")).all():
                if ds.dataset_id not in remaining_failed_ds_ids:
                    ds.status = "pending"
                    restored_failed_datasets += 1

        if clear_papers:
            fetched_rows = list(
                session.exec(select(Paper).where(Paper.status.in_(["fetched", "failed", "skipped"]))).all()  # type: ignore[attr-defined]
            )
            for p in fetched_rows:
                session.delete(p)
                cleared_papers += 1

        if reset_cursors:
            for cur_row in session.exec(select(SyncCursor)).all():
                if cur_row.last_cursor is not None:
                    cur_row.last_cursor = None
                    reset_cursor_count += 1

        if removed_batches or cleared_papers or reset_cursor_count or restored_failed_datasets:
            session.commit()
            if restored_failed_datasets or removed_batches:
                render_local_docs(session, request.app.state.workspace_dir / "docs")

    logs = getattr(request.app.state, "pipeline_logs", None)
    if logs is not None:
        logs.clear()

    state = getattr(request.app.state, "pipeline_state", None)
    if state is not None:
        fresh = create_pipeline_state()
        state.clear()
        state.update(fresh)

    return {
        "removed_batches": removed_batches,
        "cleared_papers": cleared_papers,
        "reset_cursors": reset_cursor_count,
        "restored_failed_datasets": restored_failed_datasets,
        "logs_cleared": True,
    }


@router.get("/partials/pipeline/live-logs", response_class=HTMLResponse)
def pipeline_live_logs_partial(request: Request) -> HTMLResponse:
    logs = list(getattr(request.app.state, "pipeline_logs", []))
    return templates.TemplateResponse(
        request,
        "partials/live_logs.html",
        {"live_logs": logs},
    )


@router.get("/partials/pipeline/job-log/{item_id}", response_class=HTMLResponse)
def pipeline_job_log_partial(item_id: int, request: Request) -> HTMLResponse:
    with Session(request.app.state.engine) as session:
        item = session.get(BatchItem, item_id)
        if item is None:
            raise ResourceNotFoundProblem(detail=f"检查点任务项不存在: item_id={item_id}")
        ds = session.get(Dataset, item.dataset_id)
        logs = list(session.exec(select(FailureLog).where(FailureLog.item_id == item_id)).all())
    return templates.TemplateResponse(
        request,
        "partials/job_log.html",
        {
            "item": item,
            "dataset_name": ds.name if ds is not None else f"DS-{item.dataset_id}",
            "failure_logs": logs,
        },
    )


@router.get("/partials/doc-preview/{doc_type}", response_class=HTMLResponse)
def doc_preview_partial(doc_type: str, request: Request) -> HTMLResponse:
    if doc_type not in DOC_FILES:
        raise ResourceNotFoundProblem(detail=f"不支持的文档预览类型: {doc_type}")
    docs_dir: Path = request.app.state.workspace_dir / "docs"
    filename = DOC_FILES[doc_type]
    doc_path = docs_dir / filename
    with Session(request.app.state.engine) as session:
        if not doc_path.is_file():
            render_local_docs(session, docs_dir)
    md_text = doc_path.read_text(encoding="utf-8") if doc_path.is_file() else ""
    synced_at = datetime.fromtimestamp(doc_path.stat().st_mtime, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    return templates.TemplateResponse(
        request,
        "partials/doc_preview.html",
        {
            "filename": filename,
            "synced_at": synced_at,
            "rendered_html": _render_safe_markdown(md_text),
        },
    )


@router.get("/api/pipeline/stream")
def pipeline_sse_stream(request: Request) -> StreamingResponse:
    factory = getattr(request.app.state, "sse_stream_factory", None)

    def _event_gen():
        yield "retry: 3000\n\n"
        if factory is not None:
            try:
                for chunk in factory():
                    yield chunk
            except TimeoutError:
                yield "event: warning\ndata: SSE 日志流读取超时，将在 3 秒后自动重连。\n\n"
            except Exception as exc:
                yield f"event: warning\ndata: SSE 日志流异常断开（{exc}），等待重连。\n\n"
        else:
            logs = list(getattr(request.app.state, "pipeline_logs", []))
            if logs:
                last_line = logs[-1].replace("\n", " ")
                yield f"event: log\ndata: {last_line}\n\n"
            else:
                yield "event: log\ndata: [INFO] 流水线实时事件通道已连接。\n\n"

    return StreamingResponse(_event_gen(), media_type="text/event-stream")


@router.get("/settings", response_class=HTMLResponse)
def settings_page(request: Request) -> HTMLResponse:
    settings_data = get_settings_endpoint(request)
    health = collect_health_status(request)
    return templates.TemplateResponse(
        request,
        "settings.html",
        {
            "active_nav": "settings",
            "settings": settings_data,
            "health": health,
        },
    )


@router.post("/partials/settings/proxy", response_class=HTMLResponse)
def settings_proxy_form_partial(
    request: Request,
    scheme: str = Form(default="http"),
    host: str = Form(default="127.0.0.1"),
    port: str = Form(default="7890"),
    enabled: str = Form(default="true"),
) -> HTMLResponse:
    try:
        parsed_port = int(port)
        cfg = ProxyConfig(
            scheme=scheme,  # type: ignore[arg-type]
            host=host.strip() or "127.0.0.1",
            port=parsed_port,
            enabled=enabled.lower() == "true",
        )
    except (ValueError, ValidationError) as exc:
        return HTMLResponse(
            f'<div class="text-err">代理配置校验失败（端口须为 1~65535 整数，协议仅限 http/socks5），原配置已保留：{exc}</div>',
            status_code=200,
        )

    with Session(request.app.state.engine) as session:
        saved = ProxyConfigService(session).save_proxy(cfg)
    request.app.state.proxy_cfg = saved
    return HTMLResponse(
        f'<div class="text-ok">已热保存并生效：{saved.scheme}://{saved.host}:{saved.port}（enabled={saved.enabled}）</div>',
        status_code=200,
    )


@router.post("/partials/settings/proxy-test", response_class=HTMLResponse)
def settings_proxy_test_partial(request: Request) -> HTMLResponse:
    with Session(request.app.state.engine) as session:
        proxy = _resolve_proxy_cfg(request, session)
    probe_url = getattr(request.app.state, "proxy_probe_url", _DEFAULT_PROBE_URL)
    timeout_s = getattr(request.app.state, "proxy_probe_timeout", 5.0)
    client = HttpClientFactory.build_client("overseas", proxy_cfg=proxy, timeout=timeout_s)
    try:
        resp = client.get(probe_url)
        if resp.status_code < 400:
            return HTMLResponse(
                f'<div class="text-ok">代理连通正常（HTTP {resp.status_code} · 端口 {proxy.port if proxy else "直连"}）</div>',
                status_code=200,
            )
        return HTMLResponse(
            f'<div class="text-err">代理探活返回异常状态码 HTTP {resp.status_code}</div>',
            status_code=200,
        )
    except (httpx.TimeoutException, TimeoutError):
        return HTMLResponse(
            f'<div class="text-err">代理探活超时（端口 {proxy.port if proxy else "未配置"}），请检查本地代理软件是否正常运行。</div>',
            status_code=200,
        )
    except httpx.HTTPError as exc:
        return HTMLResponse(f'<div class="text-err">代理连通失败：{exc}</div>', status_code=200)
    finally:
        client.close()
