from __future__ import annotations

from collections import deque
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import APIRouter, BackgroundTasks, File, Form, Query, Request, UploadFile
from pydantic import BaseModel, Field
from sqlmodel import Session, select

from pc_app.db import BatchJob, Dataset, Paper, SyncCursor
from pc_app.pipeline.ai_extractor import (
    AIServiceTimeoutError,
    AIValidationError,
    extract_datasets_from_section,
)
from pc_app.pipeline.batch_graph import get_staging_status, run_batch
from pc_app.pipeline.dedup import filter_and_register_candidates
from pc_app.pipeline.doc_sync import render_and_publish
from pc_app.pipeline.paper_fetcher import (
    SOURCE_REGISTRY,
    PaperMetaDTO,
    enrich_pdf_from_arxiv,
    fetch_papers,
    import_bibliography,
)
from pc_app.pipeline.pdf_processor import (
    InvalidPdfError,
    download_and_verify_pdf,
    extract_sections,
    verify_pdf_file,
)
from shared.errors import (
    InvalidPdfProblem,
    ResourceNotFoundProblem,
    UpstreamTimeoutProblem,
    ValidationProblem,
)
from shared.normalizer import normalize_name

router = APIRouter(prefix="/api/papers", tags=["papers"])

_DEFAULT_KEYWORDS = ["time series forecasting", "时间序列预测"]


class FetchPapersRequest(BaseModel):
    source_keys: list[str] = Field(default_factory=lambda: ["openalex_iclr"])
    keywords: list[str] = Field(default_factory=lambda: list(_DEFAULT_KEYWORDS))
    force_full: bool = False


def _append_log(pipeline_logs: deque[str] | None, level: str, message: str) -> None:
    if pipeline_logs is None:
        return
    ts = datetime.now().strftime("%H:%M:%S")
    pipeline_logs.append(f"[{ts}] [{level}] {message}")


def _run_fetch_job(
    engine: Any,
    source_keys: list[str],
    keywords: list[str],
    force_full: bool,
    proxy_cfg: Any,
    retry_wait_seconds: float,
    *,
    workspace_dir: Path | None = None,
    staging_dir: Path | None = None,
    ai_client: Any = None,
    storage: Any = None,
    openlist_root: str = "/ts_dataset_mirror",
    pipeline_logs: deque[str] | None = None,
    max_papers_per_run: int = 8,
) -> None:
    _append_log(pipeline_logs, "INFO", f"开始论文采集任务，共 {len(source_keys)} 个学术源：{', '.join(source_keys)}")
    with Session(engine) as session:
        for key in source_keys:
            row = session.get(SyncCursor, key)
            cursor = None if force_full else (row.last_cursor if row else None)
            try:
                res = fetch_papers(
                    key,
                    cursor=cursor,
                    keywords=keywords,
                    proxy_cfg=proxy_cfg,
                    session=session,
                    retry_wait_seconds=retry_wait_seconds,
                )
                _append_log(
                    pipeline_logs,
                    "INFO",
                    f"学术源 {key} 拉取完成：新增 {len(res.papers)} 篇，跳过重复 {res.skipped_duplicates} 篇，过滤预印本 {res.skipped_preprints} 篇",
                )
            except Exception as exc:
                _append_log(pipeline_logs, "ERROR", f"学术源 {key} 拉取失败：{exc}")
                continue

        if ai_client is None:
            _append_log(pipeline_logs, "WARN", "未配置大模型客户端，跳过自动 PDF 解析与 AI 数据集提取")
            return

        all_fetched = list(
            session.exec(
                select(Paper)
                .where(Paper.status == "fetched")
                .order_by(Paper.year.desc(), Paper.created_at.desc())
            ).all()
        )
        all_fetched.sort(key=lambda p: (0 if (p.pdf_url or "").strip() else 1, -p.year))
        pending_papers = all_fetched[:max_papers_per_run]
        if not pending_papers:
            _append_log(pipeline_logs, "INFO", "当前无待解析新论文，采集流水线结束。")
            return

        resolved_ws = workspace_dir or Path("./workspace_data")
        raw_pdfs_dir = resolved_ws / "raw_pdfs"
        docs_dir = resolved_ws / "docs"
        resolved_staging = staging_dir or (resolved_ws / "staging_datasets")

        _append_log(pipeline_logs, "INFO", f"进入自动 PDF 下载与单篇独立 AI 挖掘阶段，本轮待处理 {len(pending_papers)} 篇论文...")
        total_new_datasets = 0
        should_trigger_batch = False

        for paper_row in pending_papers:
            short_title = paper_row.title[:48]
            paper_dto = PaperMetaDTO(
                paper_id=paper_row.paper_id,
                source_key=paper_row.source_key,
                title=paper_row.title,
                normalized_title=paper_row.normalized_title,
                venue=paper_row.venue,
                year=paper_row.year,
                doi=paper_row.doi,
                pdf_url=paper_row.pdf_url,
                repo_url=paper_row.repo_url,
            )
            try:
                if not paper_dto.pdf_url.strip():
                    _append_log(pipeline_logs, "INFO", f"《{short_title}》无免费 PDF 直链，尝试 arXiv 补全...")
                    arxiv = enrich_pdf_from_arxiv(paper_dto, proxy_cfg, retry_wait_seconds=retry_wait_seconds)
                    if arxiv.matched and arxiv.pdf_url:
                        paper_row.pdf_url = arxiv.pdf_url
                        paper_dto.pdf_url = arxiv.pdf_url
                        session.commit()
                        _append_log(pipeline_logs, "INFO", f"arXiv 补全命中（相似度 {arxiv.similarity:.2f}）：{arxiv.pdf_url}")
                    else:
                        paper_row.status = "skipped"
                        session.commit()
                        reason = arxiv.conflict_reason or arxiv.error or "arXiv 未命中可用 PDF"
                        _append_log(pipeline_logs, "WARN", f"跳过《{short_title}》：{reason}")
                        continue

                verified = download_and_verify_pdf(
                    paper_dto,
                    raw_pdfs_dir,
                    proxy_cfg,
                    retry_wait_seconds=retry_wait_seconds,
                )
                paper_row.status = "parsed"
                session.commit()

                bundle = extract_sections(verified.pdf_path, paper_dto)
                if not bundle.is_readable or bundle.extraction_mode in ("unreadable_scanned", "no_dataset_signal"):
                    paper_row.status = "skipped"
                    session.commit()
                    _append_log(pipeline_logs, "WARN", f"跳过《{short_title}》：未检测到有效数据集章节（{bundle.extraction_mode}）")
                    continue

                _append_log(pipeline_logs, "INFO", f"单篇独立 AI 提取中：《{short_title}》（章节 {bundle.char_count} 字符）...")
                extraction = extract_datasets_from_section(
                    bundle,
                    ai_client,
                    retry_wait_seconds=retry_wait_seconds,
                )
                dedup = filter_and_register_candidates(extraction, session, local_docs_dir=docs_dir)
                paper_row.status = "extracted"
                session.commit()

                inserted_cnt = len(dedup.inserted_dataset_ids)
                total_new_datasets += inserted_cnt
                new_names = [d.name for d in dedup.details if d.dedup_status == "inserted_pending"]
                _append_log(
                    pipeline_logs,
                    "OK",
                    f"提取完成《{short_title}》：新增 {inserted_cnt} 份（{', '.join(new_names) or '无'}），跳过重复 {len(dedup.skipped_existing_names)} 份，待下载队列 {dedup.pending_total}/5",
                )
                if dedup.should_trigger_batch:
                    should_trigger_batch = True
            except Exception as exc:
                paper_row.status = "failed"
                session.commit()
                _append_log(pipeline_logs, "ERROR", f"论文处理异常《{short_title}》：{exc}")

        if total_new_datasets > 0 and storage is not None:
            try:
                render_and_publish(session, storage, docs_dir, remote_root=openlist_root)
                _append_log(pipeline_logs, "OK", f"已将新增的 {total_new_datasets} 份数据集清单与三文档推送至百度网盘 SVIP。")
            except Exception as exc:
                _append_log(pipeline_logs, "ERROR", f"网盘清单同步失败：{exc}")

        if should_trigger_batch and storage is not None:
            st = get_staging_status(resolved_staging, db=session)
            if not st.is_empty:
                _append_log(
                    pipeline_logs,
                    "WARN",
                    f"待下载队列已满 5 份，但暂存目录非空（残留 {len(st.remaining_entries)} 项），请清空暂存后启动批次。",
                )
            else:
                pending_rows = list(
                    session.exec(
                        select(Dataset).where(Dataset.status == "pending").order_by(Dataset.dataset_id).limit(5)
                    ).all()
                )
                target_ids = [d.dataset_id for d in pending_rows if d.dataset_id is not None]
                if len(target_ids) >= 5:
                    batch_id = f"batch_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
                    session.add(
                        BatchJob(
                            batch_id=batch_id,
                            thread_id=f"lg_{batch_id}",
                            target_size=len(target_ids),
                            status="planning",
                            staging_cleared=False,
                        )
                    )
                    session.commit()
                    _append_log(pipeline_logs, "INFO", f"待下载队列已满 5 份，自动启动 LangGraph 批次 {batch_id}...")
                    try:
                        summary = run_batch(
                            batch_id,
                            target_ids,
                            db=session,
                            storage=storage,
                            ai_client=ai_client,
                            staging_dir=resolved_staging,
                            local_docs_dir=docs_dir,
                            checkpoint_db_path=resolved_ws / "db" / "checkpoints.sqlite",
                            proxy_cfg=proxy_cfg,
                            remote_root=openlist_root,
                        )
                        _append_log(
                            pipeline_logs,
                            "OK",
                            f"批次 {batch_id} 执行完成（status={summary.status}，成功 {len(summary.succeeded_ids)}，失败 {len(summary.failed_ids)}），请清空暂存目录以放行下一批。",
                        )
                    except Exception as exc:
                        _append_log(pipeline_logs, "ERROR", f"批次 {batch_id} 执行异常：{exc}")

        _append_log(pipeline_logs, "INFO", "本轮自动论文采集与 AI 挖掘任务已结束。")


@router.post("/fetch", status_code=202)
def trigger_fetch_papers(
    payload: FetchPapersRequest,
    background_tasks: BackgroundTasks,
    request: Request,
) -> dict[str, Any]:
    invalid_keys = [k for k in payload.source_keys if k not in SOURCE_REGISTRY]
    if not payload.source_keys or invalid_keys:
        raise ValidationProblem(
            detail=f"包含未知或空的学术源标识: {invalid_keys}",
            errors=[{"loc": ["body", "source_keys"], "msg": f"unknown source_keys: {invalid_keys}"}],
        )

    job_id = f"fetch_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
    proxy_cfg = request.app.state.proxy_cfg
    proxy_desc = proxy_cfg.url if (proxy_cfg is not None and getattr(proxy_cfg, "url", None)) else "直连"
    pipeline_logs = getattr(request.app.state, "pipeline_logs", None)
    _append_log(
        pipeline_logs,
        "INFO",
        f"已受理拉取任务 {job_id}（学术源：{', '.join(payload.source_keys)}，海外通道代理：{proxy_desc}）",
    )
    background_tasks.add_task(
        _run_fetch_job,
        request.app.state.engine,
        payload.source_keys,
        payload.keywords,
        payload.force_full,
        proxy_cfg,
        request.app.state.retry_wait_seconds,
        workspace_dir=request.app.state.workspace_dir,
        staging_dir=getattr(request.app.state, "staging_dir", None),
        ai_client=request.app.state.ai_client,
        storage=getattr(request.app.state, "storage", None),
        openlist_root=getattr(request.app.state, "openlist_root", "/ts_dataset_mirror"),
        pipeline_logs=pipeline_logs,
    )
    return {
        "job_id": job_id,
        "status": "accepted",
        "sources_count": len(payload.source_keys),
    }


@router.post("/import")
async def import_papers_endpoint(
    request: Request,
    file: UploadFile = File(...),
    source_label: str = Form(default="cnki"),
) -> dict[str, Any]:
    suffix = Path(file.filename or "").suffix.lower().lstrip(".")
    if suffix not in ("bib", "csv"):
        raise ValidationProblem(
            detail=f"仅支持导入 .bib 或 .csv 文献文件，当前文件为: {file.filename}",
            errors=[{"loc": ["body", "file"], "msg": "unsupported bibliography extension"}],
        )

    raw_bytes = await file.read()
    with Session(request.app.state.engine) as session:
        res = import_bibliography(raw_bytes, suffix, source_label=source_label, session=session)  # type: ignore[arg-type]
    return {
        "total_parsed": res.total_parsed,
        "inserted_new": res.inserted_new,
        "skipped_duplicate": res.skipped_duplicate,
        "conflicts": res.conflicts,
        "errors": res.errors,
    }


def _extract_and_dedup_paper(
    *,
    request: Request,
    session: Session,
    pdf_path: Path,
    paper_dto: PaperMetaDTO,
) -> dict[str, Any]:
    bundle = extract_sections(pdf_path, paper_dto)
    ai_client = request.app.state.ai_client
    if ai_client is None and bundle.is_readable and bundle.extraction_mode not in ("unreadable_scanned", "no_dataset_signal"):
        raise ValidationProblem(detail="未配置大模型客户端，无法执行 AI 提取。")

    try:
        extraction = extract_datasets_from_section(
            bundle,
            ai_client,
            retry_wait_seconds=request.app.state.retry_wait_seconds,
        )
    except AIValidationError as exc:
        raise ValidationProblem(detail=str(exc), errors=[{"loc": ["ai_extraction"], "msg": str(exc)}]) from exc
    except AIServiceTimeoutError as exc:
        raise UpstreamTimeoutProblem(detail=str(exc), retryable=True) from exc

    docs_dir: Path = request.app.state.workspace_dir / "docs"
    dedup = filter_and_register_candidates(extraction, session, local_docs_dir=docs_dir)

    paper_row = session.get(Paper, paper_dto.paper_id)
    if paper_row is not None:
        paper_row.status = "extracted" if bundle.is_readable else "skipped"
        session.commit()

    return {
        "paper_id": paper_dto.paper_id,
        "extraction_mode": bundle.extraction_mode,
        "section_chars": bundle.char_count,
        "embedded_links_count": len(bundle.embedded_links),
        "extracted_datasets": [d.model_dump() for d in dedup.details],
        "conflicts": [*extraction.conflicts, *dedup.conflicts],
        "pending_total": dedup.pending_total,
        "batch_triggered": dedup.should_trigger_batch,
    }


@router.post("/upload-pdf")
async def upload_pdf_and_extract(
    request: Request,
    file: UploadFile = File(...),
    title: str = Form(default=""),
    venue: str = Form(default="ManualUpload"),
    year: int = Form(default=2025),
) -> dict[str, Any]:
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
        raise InvalidPdfProblem(detail=str(exc)) from exc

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
                status="parsed",
            )
        )
        session.commit()
        return _extract_and_dedup_paper(request=request, session=session, pdf_path=final_path, paper_dto=paper_dto)


@router.get("")
def list_papers(
    request: Request,
    status: str | None = Query(default=None),
    venue: str | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
) -> dict[str, Any]:
    with Session(request.app.state.engine) as session:
        stmt = select(Paper)
        if status:
            stmt = stmt.where(Paper.status == status)
        if venue:
            stmt = stmt.where(Paper.venue == venue)
        all_rows = list(session.exec(stmt.order_by(Paper.created_at.desc())).all())
        total = len(all_rows)
        offset = (page - 1) * page_size
        page_rows = all_rows[offset : offset + page_size]
        items = [
            {
                "paper_id": p.paper_id,
                "source_key": p.source_key,
                "title": p.title,
                "venue": p.venue,
                "year": p.year,
                "doi": p.doi,
                "pdf_url": p.pdf_url,
                "repo_url": p.repo_url,
                "status": p.status,
            }
            for p in page_rows
        ]
    return {"items": items, "total": total, "page": page, "page_size": page_size}


@router.post("/{paper_id}/extract")
def reextract_paper(paper_id: str, request: Request) -> dict[str, Any]:
    with Session(request.app.state.engine) as session:
        row = session.get(Paper, paper_id)
        if row is None:
            raise ResourceNotFoundProblem(detail=f"论文不存在: {paper_id}")
        pdf_path = request.app.state.workspace_dir / "raw_pdfs" / f"{paper_id}.pdf"
        if not pdf_path.is_file():
            raise ResourceNotFoundProblem(detail=f"论文 {paper_id} 的本地 PDF 文件不存在")
        paper_dto = PaperMetaDTO(
            paper_id=row.paper_id,
            source_key=row.source_key,
            title=row.title,
            normalized_title=row.normalized_title,
            venue=row.venue,
            year=row.year,
            doi=row.doi,
            pdf_url=row.pdf_url,
            repo_url=row.repo_url,
        )
        return _extract_and_dedup_paper(request=request, session=session, pdf_path=pdf_path, paper_dto=paper_dto)
