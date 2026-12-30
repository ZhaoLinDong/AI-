from __future__ import annotations

from collections import deque
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import APIRouter, BackgroundTasks, Query, Request
from pydantic import BaseModel
from sqlmodel import Session, select

from pc_app.db import BatchItem, BatchJob, Dataset, FailureLog
from pc_app.pipeline.batch_graph import (
    get_staging_status,
    pause_cleanup_and_verify_empty,
    run_batch,
)
from pc_app.routes.papers import update_pipeline_state
from shared.errors import ResourceNotFoundProblem, StagingNotEmptyProblem, ValidationProblem

router = APIRouter(tags=["batches"])


class TriggerBatchRequest(BaseModel):
    dataset_ids: list[int] | None = None
    resume_batch_id: str | None = None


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
    remote_root: str = "/ts_dataset_mirror",
    pipeline_logs: deque[str] | None = None,
    pipeline_state: dict[str, Any] | None = None,
) -> None:
    def _log(level: str, msg: str) -> None:
        if pipeline_logs is not None:
            pipeline_logs.append(f"[{datetime.now().strftime('%H:%M:%S')}] [{level}] {msg}")

    if storage is None or ai_client is None:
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
        detail=f"开始执行批次 {batch_id}（{len(dataset_ids)} 份数据集）...",
    )
    _log("INFO", f"开始执行批次 {batch_id}，包含数据集 IDs={dataset_ids}...")

    def _on_stage(node_id: str, st_kind: str, msg: str) -> None:
        if st_kind == "active":
            update_pipeline_state(pipeline_state, active_stage=node_id, detail=msg)
            _log("INFO", f"[DAG:{node_id}] {msg}")
        elif st_kind == "completed":
            update_pipeline_state(pipeline_state, completed=node_id, detail=msg)
        elif st_kind == "failed":
            update_pipeline_state(pipeline_state, failed=node_id, detail=msg)
            _log("ERROR", f"[DAG:{node_id}] {msg}")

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
                remote_root=remote_root,
                on_stage=_on_stage,
            )
            _log(
                "OK",
                f"批次 {batch_id} 完成（status={summary.status}，成功 {len(summary.succeeded_ids)}，失败 {len(summary.failed_ids)}）。",
            )
            update_pipeline_state(
                pipeline_state,
                running=False,
                active_stage=None,
                detail=f"批次 {batch_id} 已结束（成功 {len(summary.succeeded_ids)} / 失败 {len(summary.failed_ids)}）",
            )
        except Exception as exc:
            _log("ERROR", f"批次 {batch_id} 执行失败：{exc}")
            update_pipeline_state(
                pipeline_state,
                running=False,
                active_stage=None,
                detail=f"批次 {batch_id} 执行异常：{exc}",
            )
            return


@router.get("/api/batches")
def list_batches(
    request: Request,
    limit: int = Query(default=10, ge=1, le=100),
) -> dict[str, Any]:
    with Session(request.app.state.engine) as session:
        pending_count = len(list(session.exec(select(Dataset).where(Dataset.status == "pending")).all()))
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
                    "status": job.status,
                    "staging_cleared": job.staging_cleared,
                    "items": [
                        {
                            "item_id": it.item_id,
                            "dataset_id": it.dataset_id,
                            "dataset_name": ds_names.get(it.dataset_id, ""),
                            "branch_type": it.branch_type,
                            "checkpoint_ok": it.checkpoint_ok,
                            "retry_count": it.retry_count,
                        }
                        for it in items
                    ],
                }
            )
    return {
        "pending_queue_count": pending_count,
        "batch_threshold": 5,
        "batches": batches_out,
    }


@router.post("/api/batches/trigger", status_code=202)
def trigger_batch(
    payload: TriggerBatchRequest,
    background_tasks: BackgroundTasks,
    request: Request,
) -> dict[str, Any]:
    staging = _staging_dir(request)
    with Session(request.app.state.engine) as session:
        st = get_staging_status(staging, db=session)
        if not st.is_empty:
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
                    select(Dataset).where(Dataset.status == "pending").order_by(Dataset.dataset_id).limit(5)
                ).all()
            )
            target_ids = [d.dataset_id for d in pending_rows if d.dataset_id is not None]
        else:
            target_ids = list(payload.dataset_ids)

        if not target_ids or len(target_ids) > 5:
            raise ValidationProblem(
                detail=f"单批次数据集数量必须在 1~5 之间，当前为 {len(target_ids)}。",
                errors=[{"loc": ["body", "dataset_ids"], "msg": "must contain 1 to 5 dataset IDs"}],
            )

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
        getattr(request.app.state, "openlist_root", "/ts_dataset_mirror"),
        getattr(request.app.state, "pipeline_logs", None),
        getattr(request.app.state, "pipeline_state", None),
    )
    return {
        "batch_id": batch_id,
        "thread_id": thread_id,
        "status": "accepted",
        "dataset_ids": target_ids,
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
        active = session.exec(select(BatchJob).where(BatchJob.status == "running")).first()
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
