from __future__ import annotations

from collections import deque
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import APIRouter, BackgroundTasks, Query, Request
from fastapi_problem.error import Problem
from pydantic import BaseModel, Field
from sqlmodel import Session, select

from pc_app.db import BatchItem, BatchJob, Dataset, FailureLog
from pc_app.pipeline.batch_graph import (
    get_staging_status,
    pause_cleanup_and_verify_empty,
    release_interrupted_batch,
    run_batch,
)
from pc_app.routes.papers import update_pipeline_state
from shared.config import DEFAULT_MAX_BATCH_BYTES
from shared.errors import ResourceNotFoundProblem, StagingNotEmptyProblem, ValidationProblem

router = APIRouter(tags=["batches"])


class TriggerBatchRequest(BaseModel):
    dataset_ids: list[int] | None = None
    resume_batch_id: str | None = None
    max_batch_bytes: int = Field(default=DEFAULT_MAX_BATCH_BYTES, ge=1, le=DEFAULT_MAX_BATCH_BYTES)


class StagingCleanupRequest(BaseModel):
    batch_id: str | None = None


def _staging_dir(request: Request) -> Path:
    custom = getattr(request.app.state, "staging_dir", None)
    if custom is not None:
        return Path(custom)
    return Path(request.app.state.workspace_dir) / "staging_datasets"


def _run_batch_background(
    engine: Any,
    batch_id: str,
    dataset_ids: list[int],
    storage: Any,
    ai_client: Any,
    staging_dir: Path,
    workspace_dir: Path,
    proxy_cfg: Any,
    max_batch_bytes: int = DEFAULT_MAX_BATCH_BYTES,
    remote_root: str = "/ts_dataset_mirror",
    pipeline_logs: deque[str] | None = None,
    pipeline_state: dict[str, Any] | None = None,
) -> None:
    def _log(level: str, msg: str) -> None:
        if pipeline_logs is not None:
            pipeline_logs.append(f"[{datetime.now().strftime('%H:%M:%S')}] [{level}] {msg}")

    if storage is None or ai_client is None:
        with Session(engine) as session:
            zombie = session.get(BatchJob, batch_id)
            if zombie is not None and zombie.status == "planning":
                zombie.status = "failed"
                zombie.staging_cleared = True
                session.commit()
        _log("WARN", f"批次 {batch_id} 未启动：缺少 OpenList 存储或大模型配置。")
        update_pipeline_state(
            pipeline_state,
            running=False,
            active_stage=None,
            failed="plan_batch",
            detail=f"批次 {batch_id} 未启动：请检查 OpenList 密码与大模型 API Key",
        )
        return

    update_pipeline_state(
        pipeline_state,
        reset=True,
        running=True,
        active_stage="check_gate",
        detail=f"开始执行逐份上传批次 {batch_id}（候选 {len(dataset_ids)} 份，上限 {max_batch_bytes / (1024**3):.2f} GB）...",
    )
    _log("INFO", f"开始执行逐份上传批次 {batch_id}，候选数据集 IDs={dataset_ids}，容量上限={max_batch_bytes} B...")

    def _on_stage(node_id: str, st_kind: str, msg: str) -> None:
        if st_kind == "active":
            update_pipeline_state(pipeline_state, active_stage=node_id, detail=msg)
            _log("INFO", f"[DAG:{node_id}] {msg}")
        elif st_kind == "completed":
            update_pipeline_state(pipeline_state, completed=node_id, detail=msg)
            if node_id == "push_via_openlist":
                _log("OK", msg)
        elif st_kind == "failed":
            update_pipeline_state(pipeline_state, failed=node_id, detail=msg)
            _log("ERROR", f"[DAG:{node_id}] {msg}")

    last_dl_log_t = 0.0

    def _on_dl_progress(prog: Any) -> None:
        nonlocal last_dl_log_t
        if pipeline_state is not None:
            pipeline_state["download_progress"] = prog.model_dump() if prog.active else None
            pipeline_state["updated_at"] = datetime.now().strftime("%H:%M:%S")
        now_t = time.monotonic()
        if prog.active and (now_t - last_dl_log_t) >= 15.0:
            last_dl_log_t = now_t
            dl_mb = prog.downloaded_bytes / (1024 * 1024)
            tot_txt = f" / {prog.total_bytes / (1024 * 1024):.1f} MB ({prog.percent:.1f}%)" if prog.total_bytes else ""
            spd_txt = f"{prog.speed_bps / (1024 * 1024):.2f} MB/s"
            res_txt = f" [续传自 {prog.resumed_from_bytes / (1024 * 1024):.1f} MB]" if prog.resumed_from_bytes > 0 else ""
            _log("INFO", f"[DOWNLOAD] {prog.slug} ({prog.filename}): {dl_mb:.1f} MB{tot_txt} · {spd_txt}{res_txt}")

    with Session(engine) as session:
        try:
            summary = run_batch(
                batch_id,
                dataset_ids,
                db=session,
                storage=storage,
                ai_client=ai_client,
                staging_dir=staging_dir,
                local_docs_dir=workspace_dir / "docs",
                checkpoint_db_path=workspace_dir / "db" / "checkpoints.sqlite",
                proxy_cfg=proxy_cfg,
                max_batch_bytes=max_batch_bytes,
                remote_root=remote_root,
                on_stage=_on_stage,
                on_download_progress=_on_dl_progress,
            )
            warning = "，网盘文档待同步，请先保留暂存" if summary.pending_doc_sync else ""
            _log(
                "WARN" if warning else "OK",
                f"批次 {batch_id} 完成（status={summary.status}，成功 {len(summary.succeeded_ids)}，失败 {len(summary.failed_ids)}，延后 {len(summary.deferred_ids)}，已暂存 {summary.staged_bytes} B）。",
            )
            update_pipeline_state(
                pipeline_state,
                running=False,
                active_stage=None,
                detail=f"批次 {batch_id} 已结束（成功 {len(summary.succeeded_ids)} / 失败 {len(summary.failed_ids)} / 延后 {len(summary.deferred_ids)}）{warning}",
            )
        except Exception as exc:
            release_interrupted_batch(session, batch_id)
            _log("ERROR", f"批次 {batch_id} 执行失败：{exc}")
            update_pipeline_state(
                pipeline_state,
                running=False,
                active_stage=None,
                failed=(pipeline_state or {}).get("active_stage") or "plan_batch",
                detail=f"批次 {batch_id} 执行失败：{exc}",
            )
            return


@router.get("/api/batches")
def list_batches(
    request: Request,
    limit: int = Query(default=10, ge=1, le=100),
) -> dict[str, Any]:
    staging = _staging_dir(request)
    with Session(request.app.state.engine) as session:
        st = get_staging_status(staging, db=session)
        all_pending = list(session.exec(select(Dataset).where(Dataset.status == "pending")).all())
        pending_count = len(all_pending)
        actionable_count = sum(1 for d in all_pending if (d.access_url or "").strip())
        missing_url_count = pending_count - actionable_count
        jobs = list(
            session.exec(select(BatchJob).order_by(BatchJob.created_at.desc()).limit(limit)).all()
        )
        ds_names = {d.dataset_id: d.name for d in session.exec(select(Dataset)).all()}
        batches_out: list[dict[str, Any]] = []
        for job in jobs:
            items = list(
                session.exec(select(BatchItem).where(BatchItem.batch_id == job.batch_id).order_by(BatchItem.item_id)).all()
            )
            batches_out.append(
                {
                    "batch_id": job.batch_id,
                    "thread_id": job.thread_id,
                    "target_size": job.target_size,
                    "max_batch_bytes": job.max_batch_bytes,
                    "staged_bytes": job.staged_bytes,
                    "status": job.status,
                    "staging_cleared": job.staging_cleared,
                    "items": [
                        {
                            "item_id": it.item_id,
                            "dataset_id": it.dataset_id,
                            "dataset_name": ds_names.get(it.dataset_id, ""),
                            "branch_type": it.branch_type,
                            "checkpoint_ok": it.checkpoint_ok,
                            "retained": bool(it.staged_artifact),
                            "executed_at": it.executed_at,
                            "retry_count": it.retry_count,
                        }
                        for it in items
                    ],
                }
            )
    return {
        "pending_queue_count": pending_count,
        "actionable_pending_count": actionable_count,
        "missing_url_pending_count": missing_url_count,
        "staging_used_bytes": st.total_bytes,
        "max_batch_bytes": DEFAULT_MAX_BATCH_BYTES,
        "batches": batches_out,
    }


def enqueue_single_dataset_batch(
    session: Session,
    background_tasks: BackgroundTasks,
    request: Request,
    dataset_id: int,
) -> str | None:
    staging = _staging_dir(request)
    st = get_staging_status(staging, db=session)
    if not st.can_start:
        return None
    active = session.exec(
        select(BatchJob).where(BatchJob.status.in_(["planning", "running"]))  # type: ignore[attr-defined]
    ).first()
    if active is not None:
        return None

    batch_id = f"batch_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
    thread_id = f"lg_{batch_id}"
    session.add(
        BatchJob(
            batch_id=batch_id,
            thread_id=thread_id,
            target_size=1,
            max_batch_bytes=DEFAULT_MAX_BATCH_BYTES,
            staged_bytes=0,
            status="planning",
            staging_cleared=False,
        )
    )
    session.commit()

    background_tasks.add_task(
        _run_batch_background,
        request.app.state.engine,
        batch_id,
        [dataset_id],
        getattr(request.app.state, "storage", None),
        request.app.state.ai_client,
        staging,
        request.app.state.workspace_dir,
        request.app.state.proxy_cfg,
        DEFAULT_MAX_BATCH_BYTES,
        getattr(request.app.state, "openlist_root", "/ts_dataset_mirror"),
        getattr(request.app.state, "pipeline_logs", None),
        getattr(request.app.state, "pipeline_state", None),
    )
    return batch_id


@router.post("/api/batches/trigger", status_code=202)
def trigger_batch(
    payload: TriggerBatchRequest,
    background_tasks: BackgroundTasks,
    request: Request,
) -> dict[str, Any]:
    staging = _staging_dir(request)
    with Session(request.app.state.engine) as session:
        active_job = session.exec(
            select(BatchJob).where(BatchJob.status.in_(["planning", "running"]))  # type: ignore[attr-defined]
        ).first()
        if active_job is not None:
            raise Problem(
                status=409,
                title="Batch Already Running",
                type_="urn:ts-mirror:problem:batch-already-running",
                detail=f"批次 {active_job.batch_id} 正在执行中（status={active_job.status}），禁止重复并发触发。",
                batch_id=active_job.batch_id,
            )

        st = get_staging_status(staging, db=session)
        if not st.can_start:
            raise StagingNotEmptyProblem(
                detail=(
                    f"本地暂存目录 {st.staging_dir} 非空（残留 {len(st.remaining_entries)} 项），"
                    "禁止启动新批次，请先清空并完成空目录校验。"
                ),
                staging_dir=st.staging_dir,
                file_count=st.file_count,
                remaining_entries=st.remaining_entries,
            )

        if payload.dataset_ids is None:
            pending_rows = list(
                session.exec(
                    select(Dataset)
                    .where(Dataset.status == "pending", Dataset.access_url != "")
                    .order_by(Dataset.dataset_id)
                    .limit(50)
                ).all()
            )
            target_ids = [d.dataset_id for d in pending_rows if d.dataset_id is not None]
            if not target_ids:
                total_pending = len(list(session.exec(select(Dataset).where(Dataset.status == "pending")).all()))
                if total_pending > 0:
                    raise ValidationProblem(
                        detail=(
                            f"当前共有 {total_pending} 份待下载数据集，但均缺失原始下载链接（manual_or_unknown），"
                            "请先在详情页编辑补全链接或通过人工入库提交链接后再启动批次。"
                        ),
                        errors=[{"loc": ["body", "dataset_ids"], "msg": "no pending datasets with access_url"}],
                    )
        else:
            target_ids = list(payload.dataset_ids)

        if not target_ids:
            raise ValidationProblem(
                detail="批次待下载数据集列表不能为空（至少需要 1 份含有效链接的数据集）。",
                errors=[{"loc": ["body", "dataset_ids"], "msg": "must contain at least 1 dataset ID"}],
            )

        if len(set(target_ids)) != len(target_ids):
            raise ValidationProblem(detail="同一批次不能重复指定数据集 ID")
        missing_ids = [ds_id for ds_id in target_ids if session.get(Dataset, ds_id) is None]
        if missing_ids:
            raise ResourceNotFoundProblem(detail=f"以下数据集 ID 不存在: {missing_ids}")

        batch_id = (
            payload.resume_batch_id
            or f"batch_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
        )
        thread_id = f"lg_{batch_id}"

        if session.get(BatchJob, batch_id) is None:
            session.add(
                BatchJob(
                    batch_id=batch_id,
                    thread_id=thread_id,
                    target_size=len(target_ids),
                    max_batch_bytes=payload.max_batch_bytes,
                    staged_bytes=0,
                    status="planning",
                    staging_cleared=False,
                )
            )
            session.commit()

    background_tasks.add_task(
        _run_batch_background,
        request.app.state.engine,
        batch_id,
        target_ids,
        getattr(request.app.state, "storage", None),
        request.app.state.ai_client,
        staging,
        request.app.state.workspace_dir,
        request.app.state.proxy_cfg,
        payload.max_batch_bytes,
        getattr(request.app.state, "openlist_root", "/ts_dataset_mirror"),
        getattr(request.app.state, "pipeline_logs", None),
        getattr(request.app.state, "pipeline_state", None),
    )
    return {
        "batch_id": batch_id,
        "thread_id": thread_id,
        "status": "accepted",
        "dataset_ids": target_ids,
        "max_batch_bytes": payload.max_batch_bytes,
    }


@router.get("/api/staging/status")
def staging_status_endpoint(request: Request) -> dict[str, Any]:
    with Session(request.app.state.engine) as session:
        st = get_staging_status(_staging_dir(request), db=session)
    return st.model_dump()


@router.post("/api/staging/cleanup")
def staging_cleanup_endpoint(
    request: Request,
    payload: StagingCleanupRequest | None = None,
) -> dict[str, Any]:
    with Session(request.app.state.engine) as session:
        active = session.exec(select(BatchJob).where(BatchJob.status.in_(["planning", "running"]))).first()
        if active is not None:
            raise StagingNotEmptyProblem(
                detail=f"批次 {active.batch_id} 正在执行中，禁止提前清空暂存目录。",
                batch_id=active.batch_id,
            )
        result = pause_cleanup_and_verify_empty(
            payload.batch_id if payload else None,
            _staging_dir(request),
            db=session,
            retry_wait_seconds=request.app.state.retry_wait_seconds,
        )
    return result.model_dump()


@router.get("/api/failures")
def list_failures(
    request: Request,
    resolved: bool | None = Query(default=None),
) -> dict[str, Any]:
    with Session(request.app.state.engine) as session:
        stmt = select(FailureLog)
        if resolved is not None:
            stmt = stmt.where(FailureLog.resolved == resolved)
        rows = list(session.exec(stmt.order_by(FailureLog.failed_at.desc(), FailureLog.log_id.desc())).all())
        items = [
            {
                "log_id": r.log_id,
                "dataset_id": r.dataset_id,
                "dataset_name": r.dataset_name,
                "item_id": r.item_id,
                "retry_count": r.retry_count,
                "error_reason": r.error_reason,
                "failed_at": r.failed_at.strftime("%Y-%m-%d %H:%M:%S"),
                "resolved": r.resolved,
            }
            for r in rows
        ]
    return {"total": len(items), "items": items}
