from __future__ import annotations

import json
import os
import re
import stat
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, TypedDict

import httpx
import openai
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel, Field, ValidationError
from sqlmodel import Session, select
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_fixed

from pc_app.db import BatchItem, BatchJob, Dataset, FailureLog
from pc_app.pipeline.acquirers import (
    AcquireArtifact,
    VerificationResult,
    execute_code_build,
    execute_direct_download,
    verify_checkpoint,
)
from pc_app.pipeline.ai_extractor import StructuredAIClient
from pc_app.pipeline.doc_sync import DocSyncPublishError, publish_dataset, render_and_publish
from shared.config import ProxyConfig
from shared.openlist_client import StorageAdapter, StorageError
from shared.schemas import BatchExecutionPlan, BatchTaskPlanItem, DatasetDTO

_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
_CTRL_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_WS_COLLAPSE_RE = re.compile(r"[\r\n\t]+")

_BARE_GIT_REPO_RE = re.compile(
    r"^https?://(?:www\.)?(?:github|gitlab)\.com/[^/\s]+/[^/\s]+(?:\.git)?/?$",
    re.IGNORECASE,
)

PLAN_BATCH_SYSTEM_PROMPT = """你是时序预测数据集自动化采集规划专家。
请根据输入的 1~5 份待下载数据集元信息，严格按照 BatchExecutionPlan JSON Schema 输出批次执行计划。
路由硬规则：
1. drive.google.com 链接 → branch_type="direct_download", download_tool="gdown"；
2. huggingface.co/datasets/ 链接 → branch_type="direct_download", download_tool="huggingface_hub"；
3. 直接指向 .csv/.zip/.tar.gz/.npz/GitHub Raw 的直链 → branch_type="direct_download", download_tool="httpx"；
4. 指向 Git 代码仓库根目录（.git 或需脚本构建）→ branch_type="code_build", download_tool="gitpython"；
5. 严禁篡改或编造输入清单之外的 source_url 与 dataset_id。"""


class BatchPlanningError(ValueError):
    pass


class BatchPlanningConflictError(BatchPlanningError):
    pass


class BatchPlanningTimeoutError(RuntimeError):
    pass


class StagingGateError(ValueError):
    pass


class StagingStatus(BaseModel):
    staging_dir: str
    is_empty: bool
    file_count: int
    total_bytes: int
    batch_paused: bool
    remaining_entries: list[str] = Field(default_factory=list)


class StagingGateResult(BaseModel):
    batch_id: str | None = None
    staging_dir: str
    is_empty: bool
    staging_cleared: bool
    batch_status: str
    remaining_files: list[str] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)


class BatchGraphState(TypedDict, total=False):
    batch_id: str
    thread_id: str
    staging_dir: str
    datasets: list[dict[str, Any]]
    plan: dict[str, Any] | None
    item_ids: dict[int, int]
    current_index: int
    retry_count: int
    last_error: str
    current_artifact: dict[str, Any] | None
    succeeded_ids: list[int]
    failed_ids: list[int]
    events: list[dict[str, Any]]
    gate_blocked: bool
    batch_paused: bool
    staging_is_empty: bool


class FailureLogDTO(BaseModel):
    log_id: int
    dataset_id: int
    item_id: int
    dataset_name: str
    retry_count: int
    error_reason: str
    resolved: bool
    failed_at: str


class BatchRunSummary(BaseModel):
    batch_id: str
    thread_id: str
    status: str
    succeeded_ids: list[int]
    failed_ids: list[int]
    staging_cleared: bool
    gate_blocked: bool = False


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def sanitize_error_reason(raw: object, *, max_len: int = 1024) -> str:
    if isinstance(raw, bytes):
        text = raw.decode("utf-8", errors="replace")
    elif raw is None:
        text = ""
    else:
        text = str(raw)
    text = _ANSI_ESCAPE_RE.sub("", text)
    text = _CTRL_CHARS_RE.sub("", text)
    text = _WS_COLLAPSE_RE.sub(" ", text).strip()
    if not text:
        return "未知错误（未提供异常详情）"
    return text[:max_len]


def record_terminal_failure(
    dataset_id: int,
    item_id: int,
    error_reason: object,
    retry_count: int,
    db: Session,
    storage: StorageAdapter,
    local_docs_dir: Path,
    *,
    remote_root: str = "/ts_dataset_mirror",
) -> FailureLogDTO:
    ds = db.get(Dataset, dataset_id)
    if ds is None:
        raise ValueError(f"数据集不存在: dataset_id={dataset_id}")
    item = db.get(BatchItem, item_id)
    if item is None:
        raise ValueError(f"批次检查点项不存在: item_id={item_id}")
    if item.dataset_id != dataset_id:
        raise ValueError(
            f"批次检查点项 item_id={item_id} 归属 dataset_id={item.dataset_id}，与传入 dataset_id={dataset_id} 不匹配"
        )

    now = _utcnow()
    clean_reason = sanitize_error_reason(error_reason)
    ds.status = "failed"
    ds.updated_at = now
    item.checkpoint_ok = False
    item.retry_count = retry_count
    item.executed_at = now
    log = FailureLog(
        dataset_id=dataset_id,
        item_id=item_id,
        dataset_name=ds.name,
        retry_count=retry_count,
        error_reason=clean_reason,
        resolved=False,
        failed_at=now,
    )
    db.add(log)
    db.commit()
    db.refresh(log)
    assert log.log_id is not None

    render_and_publish(db, storage, local_docs_dir, remote_root=remote_root)

    return FailureLogDTO(
        log_id=log.log_id,
        dataset_id=log.dataset_id,
        item_id=log.item_id,
        dataset_name=log.dataset_name,
        retry_count=log.retry_count,
        error_reason=log.error_reason,
        resolved=log.resolved,
        failed_at=log.failed_at.strftime("%Y-%m-%d %H:%M:%S"),
    )


def _validate_plan_against_inputs(plan: BatchExecutionPlan, datasets: list[DatasetDTO]) -> None:
    expected_ids = [d.dataset_id for d in datasets]
    actual_ids = [t.dataset_id for t in plan.tasks]
    if sorted(actual_ids) != sorted(expected_ids):
        raise BatchPlanningError(f"规划任务 dataset_id 集合不匹配：预期 {expected_ids}，实测 {actual_ids}")

    by_id = {d.dataset_id: d for d in datasets}
    for task in plan.tasks:
        src = by_id[task.dataset_id]
        if task.source_url.strip() != src.access_url.strip():
            raise BatchPlanningError(
                f"数据集 {src.name} 的 source_url ({task.source_url}) 与输入清单 ({src.access_url}) 不一致，疑似编造"
            )
        if task.branch_type == "direct_download" and _BARE_GIT_REPO_RE.match(task.source_url):
            raise BatchPlanningConflictError(
                f"数据集 {src.name} 链接 {task.source_url} 指向裸 Git 代码仓库，不应规划为 direct_download，请改走 code_build"
            )


def plan_batch_tasks(
    batch_id: str,
    datasets: list[DatasetDTO],
    ai_client: StructuredAIClient,
    *,
    max_retries: int = 3,
    retry_wait_seconds: float = 0.5,
) -> BatchExecutionPlan:
    if not datasets or len(datasets) > 5:
        raise BatchPlanningError(f"单批次数据集数量必须在 1~5 之间，当前为 {len(datasets)}")

    seen_ids: set[int] = set()
    for ds in datasets:
        if ds.dataset_id in seen_ids:
            raise BatchPlanningConflictError(f"批次内存在重复 dataset_id={ds.dataset_id}")
        seen_ids.add(ds.dataset_id)
        if not ds.access_url.strip():
            raise BatchPlanningError(f"数据集 {ds.name} (id={ds.dataset_id}) 缺失 access_url，禁止编造链接，请人工补全")

    payload_text = json.dumps(
        {
            "batch_id": batch_id,
            "datasets": [
                {
                    "dataset_id": d.dataset_id,
                    "slug": d.slug,
                    "name": d.name,
                    "acquisition_type": d.acquisition_type,
                    "access_url": d.access_url,
                    "access_method": d.access_method,
                }
                for d in datasets
            ],
        },
        ensure_ascii=False,
        indent=2,
    )

    transport_errors = (TimeoutError, httpx.TimeoutException, openai.APITimeoutError, openai.RateLimitError)
    last_err: Exception | None = None

    for attempt_idx in range(max_retries):
        user_msg = payload_text if last_err is None else f"{payload_text}\n\n[上次规划校验失败，请修正]: {last_err}"
        messages = [
            {"role": "system", "content": PLAN_BATCH_SYSTEM_PROMPT},
            {"role": "user", "content": user_msg},
        ]
        retrying = Retrying(
            stop=stop_after_attempt(3),
            wait=wait_fixed(retry_wait_seconds),
            retry=retry_if_exception_type(transport_errors),
            reraise=True,
        )
        try:
            plan: BatchExecutionPlan | None = None
            for t_attempt in retrying:
                with t_attempt:
                    plan = ai_client.create(
                        response_model=BatchExecutionPlan,
                        messages=messages,
                        max_retries=1,
                        temperature=0.0,
                    )
            assert plan is not None
            _validate_plan_against_inputs(plan, datasets)
            return plan
        except transport_errors as exc:
            raise BatchPlanningTimeoutError(f"plan_batch 模型规划超时（重试 3 次失败）: {exc}") from exc
        except BatchPlanningConflictError as exc:
            last_err = exc
            if attempt_idx + 1 >= max_retries:
                raise
        except (ValidationError, BatchPlanningError, ValueError) as exc:
            last_err = exc
            if attempt_idx + 1 >= max_retries:
                raise BatchPlanningError(f"plan_batch 连续 {max_retries} 次校验失败: {exc}") from exc

    raise BatchPlanningError(f"plan_batch 校验失败: {last_err}")


@contextmanager
def open_sqlite_checkpointer(db_path: Path) -> Iterator[SqliteSaver]:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with SqliteSaver.from_conn_string(str(db_path)) as saver:
        yield saver


def _default_check_gate(state: BatchGraphState) -> dict[str, Any]:
    staging = Path(state["staging_dir"])
    is_empty = (not staging.exists()) or (len(list(staging.iterdir())) == 0)
    return {"gate_blocked": not is_empty, "staging_is_empty": is_empty}


def _default_passthrough(_state: BatchGraphState) -> dict[str, Any]:
    return {}


def _default_advance_or_pause(state: BatchGraphState) -> dict[str, Any]:
    tasks = (state.get("plan") or {}).get("tasks") or []
    next_idx = state.get("current_index", 0) + 1
    if next_idx < len(tasks):
        return {"current_index": next_idx, "retry_count": 0, "last_error": "", "current_artifact": None}
    return {"batch_paused": True}


def _default_pause_and_cleanup(state: BatchGraphState) -> dict[str, Any]:
    return {"batch_paused": True}


def _default_verify_staging_empty(state: BatchGraphState) -> dict[str, Any]:
    staging = Path(state["staging_dir"])
    is_empty = (not staging.exists()) or (len(list(staging.iterdir())) == 0)
    return {"staging_is_empty": is_empty, "batch_paused": not is_empty}


def build_batch_graph(
    *,
    checkpointer: Any = None,
    gate_fn: Callable[[BatchGraphState], dict[str, Any]] | None = None,
    plan_fn: Callable[[BatchGraphState], dict[str, Any]] | None = None,
    download_fn: Callable[[BatchGraphState], dict[str, Any]] | None = None,
    code_build_fn: Callable[[BatchGraphState], dict[str, Any]] | None = None,
    verify_fn: Callable[[BatchGraphState], dict[str, Any]] | None = None,
    failure_fn: Callable[[BatchGraphState], dict[str, Any]] | None = None,
    push_fn: Callable[[BatchGraphState], dict[str, Any]] | None = None,
    cleanup_fn: Callable[[BatchGraphState], dict[str, Any]] | None = None,
    verify_empty_fn: Callable[[BatchGraphState], dict[str, Any]] | None = None,
) -> Any:
    builder: StateGraph = StateGraph(BatchGraphState)

    builder.add_node("check_gate", gate_fn or _default_check_gate)
    builder.add_node("plan_batch", plan_fn or _default_passthrough)
    builder.add_node("route_branch", _default_passthrough)
    builder.add_node("exec_download", download_fn or _default_passthrough)
    builder.add_node("exec_code_build", code_build_fn or _default_passthrough)
    builder.add_node("verify_checkpoint", verify_fn or _default_passthrough)
    builder.add_node("record_failure", failure_fn or _default_passthrough)
    builder.add_node("push_via_openlist", push_fn or _default_passthrough)
    builder.add_node("advance_or_pause", _default_advance_or_pause)
    builder.add_node("pause_and_cleanup", cleanup_fn or _default_pause_and_cleanup)
    builder.add_node("verify_staging_empty", verify_empty_fn or _default_verify_staging_empty)

    builder.add_edge(START, "check_gate")
    builder.add_conditional_edges(
        "check_gate",
        lambda s: "blocked" if s.get("gate_blocked") else "proceed",
        {"blocked": END, "proceed": "plan_batch"},
    )
    builder.add_edge("plan_batch", "route_branch")

    def _pick_branch(state: BatchGraphState) -> str:
        tasks = (state.get("plan") or {}).get("tasks") or []
        idx = state.get("current_index", 0)
        if idx >= len(tasks):
            return "pause"
        branch = tasks[idx].get("branch_type", "direct_download")
        return "code_build" if branch == "code_build" else "direct_download"

    builder.add_conditional_edges(
        "route_branch",
        _pick_branch,
        {"direct_download": "exec_download", "code_build": "exec_code_build", "pause": "pause_and_cleanup"},
    )
    builder.add_edge("exec_download", "verify_checkpoint")
    builder.add_edge("exec_code_build", "verify_checkpoint")

    def _after_verify(state: BatchGraphState) -> str:
        if state.get("last_error"):
            return "retry" if state.get("retry_count", 0) < 3 else "fail"
        return "ok"

    builder.add_conditional_edges(
        "verify_checkpoint",
        _after_verify,
        {"retry": "route_branch", "fail": "record_failure", "ok": "push_via_openlist"},
    )
    builder.add_edge("record_failure", "advance_or_pause")
    builder.add_edge("push_via_openlist", "advance_or_pause")

    builder.add_conditional_edges(
        "advance_or_pause",
        lambda s: "pause" if s.get("batch_paused") else "next",
        {"next": "route_branch", "pause": "pause_and_cleanup"},
    )
    builder.add_edge("pause_and_cleanup", "verify_staging_empty")
    builder.add_edge("verify_staging_empty", END)

    return builder.compile(checkpointer=checkpointer)


def export_graph_dag_json(compiled_graph: Any) -> dict[str, Any]:
    drawable = compiled_graph.get_graph()
    nodes = [
        {"id": node_id, "label": node_id}
        for node_id in drawable.nodes
        if node_id not in ("__start__", "__end__")
    ]
    edges = [
        {
            "source": edge.source,
            "target": edge.target,
            "conditional": bool(edge.conditional),
            "label": str(edge.data) if edge.data else "",
        }
        for edge in drawable.edges
        if edge.source != "__start__" and edge.target != "__end__"
    ]
    return {"nodes": nodes, "edges": edges}


def _dataset_to_dto(ds: Dataset) -> DatasetDTO:
    assert ds.dataset_id is not None
    return DatasetDTO(
        dataset_id=ds.dataset_id,
        slug=ds.slug,
        name=ds.name,
        normalized_name=ds.normalized_name,
        acquisition_type=ds.acquisition_type,  # type: ignore[arg-type]
        access_url=ds.access_url,
        access_method=ds.access_method,
        status=ds.status,  # type: ignore[arg-type]
        mirror_path=ds.mirror_path,
        file_size=ds.file_size,
        sha256=ds.sha256,
        domain=ds.domain,
        summary=ds.summary,
    )


def run_batch(
    batch_id: str,
    dataset_ids: list[int],
    *,
    db: Session,
    storage: StorageAdapter,
    ai_client: StructuredAIClient,
    staging_dir: Path,
    local_docs_dir: Path,
    checkpoint_db_path: Path,
    proxy_cfg: ProxyConfig | None = None,
    direct_downloader: Callable[..., AcquireArtifact] | None = None,
    code_builder: Callable[..., AcquireArtifact] | None = None,
    verifier: Callable[[AcquireArtifact, list[str]], VerificationResult] | None = None,
    upload_retry_wait_seconds: float = 0.0,
    remote_root: str = "/ts_dataset_mirror",
    on_stage: Callable[[str, str, str], None] | None = None,
) -> BatchRunSummary:
    def _emit(node_id: str, status: str, detail: str = "") -> None:
        if on_stage is not None:
            on_stage(node_id, status, detail)

    staging_dir.mkdir(parents=True, exist_ok=True)
    thread_id = f"lg_{batch_id}"

    _emit("check_gate", "active", f"校验暂存目录空门禁：{staging_dir}")
    if any(p.name != ".gitkeep" for p in staging_dir.iterdir()):
        _emit("check_gate", "failed", "暂存目录非空，已阻断新批次启动")
        return BatchRunSummary(
            batch_id=batch_id,
            thread_id=thread_id,
            status="blocked",
            succeeded_ids=[],
            failed_ids=[],
            staging_cleared=False,
            gate_blocked=True,
        )
    _emit("check_gate", "completed", "暂存目录为空（0 B），放行本批次")

    ds_rows: list[Dataset] = []
    for ds_id in dataset_ids:
        ds = db.get(Dataset, ds_id)
        if ds is None:
            raise ValueError(f"数据集不存在: dataset_id={ds_id}")
        ds_rows.append(ds)
    ds_dtos = [_dataset_to_dto(d) for d in ds_rows]

    job = db.get(BatchJob, batch_id)
    if job is None:
        job = BatchJob(
            batch_id=batch_id,
            thread_id=thread_id,
            target_size=len(ds_rows),
            status="planning",
            staging_cleared=False,
        )
        db.add(job)
        db.commit()

    dl_runner = direct_downloader or execute_direct_download
    build_runner = code_builder or execute_code_build
    verify_runner = verifier or verify_checkpoint

    def _plan_node(_state: BatchGraphState) -> dict[str, Any]:
        _emit("plan_batch", "active", f"独立 AI 会话规划批次 {batch_id}（{len(ds_dtos)} 份数据集）...")
        plan = plan_batch_tasks(batch_id, ds_dtos, ai_client, retry_wait_seconds=0.0)
        item_map: dict[int, int] = {}
        for task in plan.tasks:
            item = BatchItem(
                batch_id=batch_id,
                dataset_id=task.dataset_id,
                branch_type=task.branch_type,
                checkpoint_ok=False,
                retry_count=0,
            )
            db.add(item)
            db.flush()
            assert item.item_id is not None
            item_map[task.dataset_id] = item.item_id
        batch_row = db.get(BatchJob, batch_id)
        assert batch_row is not None
        batch_row.status = "running"
        db.commit()
        _emit("plan_batch", "completed", f"批次 {batch_id} 规划完成，共 {len(plan.tasks)} 个检查点")
        return {
            "plan": plan.model_dump(),
            "item_ids": item_map,
            "current_index": 0,
            "retry_count": 0,
            "last_error": "",
            "succeeded_ids": [],
            "failed_ids": [],
        }

    def _current_task(state: BatchGraphState) -> BatchTaskPlanItem:
        tasks = (state.get("plan") or {}).get("tasks") or []
        return BatchTaskPlanItem.model_validate(tasks[state.get("current_index", 0)])

    def _run_acquire(state: BatchGraphState, branch: str) -> dict[str, Any]:
        task = _current_task(state)
        node_name = "exec_code_build" if branch == "code_build" else "exec_download"
        _emit("route_branch", "completed", f"分流至 {branch}：{task.slug}")
        _emit(node_name, "active", f"正在获取数据集：{task.slug}（第 {state.get('retry_count', 0) + 1} 次尝试）")
        try:
            if branch == "code_build":
                artifact = build_runner(task, staging_dir, proxy_cfg, ai_client)
            else:
                artifact = dl_runner(task, staging_dir, proxy_cfg)
            _emit(node_name, "completed", f"本地产物已就绪：{task.slug}")
            return {
                "current_artifact": artifact.model_dump(mode="json"),
                "last_error": "",
            }
        except BaseException as exc:
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                raise
            next_retry = state.get("retry_count", 0) + 1
            reason = sanitize_error_reason(exc.args[0] if exc.args else str(exc))
            _emit(node_name, "failed", f"{task.slug} 第 {next_retry} 次尝试失败：{reason}")
            item_id = (state.get("item_ids") or {}).get(task.dataset_id)
            if item_id is not None:
                item_row = db.get(BatchItem, item_id)
                if item_row is not None:
                    item_row.retry_count = next_retry
                    db.commit()
            return {
                "current_artifact": None,
                "retry_count": next_retry,
                "last_error": reason,
            }

    def _verify_node(state: BatchGraphState) -> dict[str, Any]:
        if state.get("last_error"):
            return {}
        task = _current_task(state)
        _emit("verify_checkpoint", "active", f"检查点校验（体积/SHA256/扩展名）：{task.slug}")
        raw_art = state.get("current_artifact")
        if not raw_art:
            next_retry = state.get("retry_count", 0) + 1
            _emit("verify_checkpoint", "failed", f"{task.slug} 缺少待校验产物")
            return {"retry_count": next_retry, "last_error": "缺少待校验产物"}
        artifact = AcquireArtifact.model_validate(raw_art)
        ver = verify_runner(artifact, task.expected_extensions)
        if not ver.passed:
            next_retry = state.get("retry_count", 0) + 1
            _emit("verify_checkpoint", "failed", f"{task.slug} 校验未通过：{ver.failure_reason}")
            item_id = (state.get("item_ids") or {}).get(task.dataset_id)
            if item_id is not None:
                item_row = db.get(BatchItem, item_id)
                if item_row is not None:
                    item_row.retry_count = next_retry
                    db.commit()
            return {
                "retry_count": next_retry,
                "last_error": sanitize_error_reason(ver.failure_reason),
            }
        _emit("verify_checkpoint", "completed", f"{task.slug} 校验通过（{ver.file_size} B）")
        return {
            "last_error": "",
            "current_artifact": {
                **raw_art,
                "file_size": ver.file_size,
                "sha256": ver.sha256,
            },
        }

    def _push_node(state: BatchGraphState) -> dict[str, Any]:
        task = _current_task(state)
        _emit("push_via_openlist", "active", f"国内网上传至百度网盘 SVIP 并同步三文档：{task.slug}")
        art = state.get("current_artifact") or {}
        local_path = Path(art["local_path"])
        item_id = (state.get("item_ids") or {})[task.dataset_id]
        target_mirror_path = f"{task.target_mirror_dir.rstrip('/')}/{local_path.name}"

        retrying = Retrying(
            stop=stop_after_attempt(3),
            wait=wait_fixed(upload_retry_wait_seconds),
            retry=retry_if_exception_type((StorageError, DocSyncPublishError)),
            reraise=True,
        )
        try:
            for attempt in retrying:
                with attempt:
                    try:
                        ds = db.get(Dataset, task.dataset_id)
                        item_row = db.get(BatchItem, item_id)
                        assert ds is not None and item_row is not None
                        now = _utcnow()
                        ds.status = "downloaded"
                        ds.mirror_path = target_mirror_path
                        ds.file_size = int(art["file_size"])
                        ds.sha256 = str(art["sha256"])
                        ds.downloaded_at = now
                        ds.updated_at = now
                        item_row.checkpoint_ok = True
                        item_row.retry_count = state.get("retry_count", 0)
                        item_row.executed_at = now
                        db.flush()
                        publish_dataset(
                            db,
                            storage,
                            task.dataset_id,
                            local_path,
                            local_docs_dir,
                            remote_root=remote_root,
                        )
                        db.commit()
                    except Exception:
                        db.rollback()
                        raise
            _emit("push_via_openlist", "completed", f"已上传 SVIP 并同步权威清单：{task.slug}")
            return {"succeeded_ids": [*state.get("succeeded_ids", []), task.dataset_id]}
        except (StorageError, DocSyncPublishError) as exc:
            _emit("record_failure", "failed", f"{task.slug} 网盘上传失败：{exc}")
            record_terminal_failure(
                dataset_id=task.dataset_id,
                item_id=item_id,
                error_reason=f"网盘上传或清单强同步连续 3 次失败: {exc}",
                retry_count=3,
                db=db,
                storage=storage,
                local_docs_dir=local_docs_dir,
                remote_root=remote_root,
            )
            return {"failed_ids": [*state.get("failed_ids", []), task.dataset_id]}

    def _failure_node(state: BatchGraphState) -> dict[str, Any]:
        task = _current_task(state)
        _emit("record_failure", "failed", f"{task.slug} 3 次重试均失败，已强同步《失败记录.md》")
        item_id = (state.get("item_ids") or {})[task.dataset_id]
        record_terminal_failure(
            dataset_id=task.dataset_id,
            item_id=item_id,
            error_reason=state.get("last_error", ""),
            retry_count=state.get("retry_count", 3),
            db=db,
            storage=storage,
            local_docs_dir=local_docs_dir,
            remote_root=remote_root,
        )
        return {"failed_ids": [*state.get("failed_ids", []), task.dataset_id]}

    def _pause_node(_state: BatchGraphState) -> dict[str, Any]:
        _emit("pause_and_cleanup", "active", "本批次 5 份检查点已收官，已暂停等待清空本地暂存目录")
        batch_row = db.get(BatchJob, batch_id)
        if batch_row is not None:
            batch_row.status = "paused_cleanup"
            batch_row.staging_cleared = False
            db.commit()
        return {"batch_paused": True}

    with open_sqlite_checkpointer(checkpoint_db_path) as saver:
        graph = build_batch_graph(
            checkpointer=saver,
            plan_fn=_plan_node,
            download_fn=lambda s: _run_acquire(s, "direct_download"),
            code_build_fn=lambda s: _run_acquire(s, "code_build"),
            verify_fn=_verify_node,
            push_fn=_push_node,
            failure_fn=_failure_node,
            cleanup_fn=_pause_node,
        )
        final_state = graph.invoke(
            {
                "batch_id": batch_id,
                "thread_id": thread_id,
                "staging_dir": str(staging_dir),
                "datasets": [d.model_dump() for d in ds_dtos],
            },
            config={"configurable": {"thread_id": thread_id}, "recursion_limit": 120},
        )

    batch_row = db.get(BatchJob, batch_id)
    assert batch_row is not None
    return BatchRunSummary(
        batch_id=batch_id,
        thread_id=thread_id,
        status=batch_row.status,
        succeeded_ids=list(final_state.get("succeeded_ids") or []),
        failed_ids=list(final_state.get("failed_ids") or []),
        staging_cleared=bool(batch_row.staging_cleared),
        gate_blocked=bool(final_state.get("gate_blocked", False)),
    )


def _validate_staging_root(staging_dir: Path | None) -> Path:
    if staging_dir is None:
        raise StagingGateError("专用暂存目录路径配置缺失，拒绝扫描或删除任何目录。")
    raw = str(staging_dir).strip()
    if not raw or raw in (".", ".."):
        raise StagingGateError(f"非法的暂存目录路径: {raw!r}")
    resolved = staging_dir.resolve()
    if resolved == resolved.parent:
        raise StagingGateError(f"禁止将文件系统根目录作为暂存目录: {resolved}")
    forbidden_roots = {Path.home().resolve(), Path("C:/Windows").resolve(), Path("/etc"), Path("/usr"), Path("/bin")}
    if resolved in forbidden_roots:
        raise StagingGateError(f"禁止将系统或用户主目录作为暂存目录: {resolved}")
    return resolved


def get_staging_status(staging_dir: Path | None, db: Session | None = None) -> StagingStatus:
    root = _validate_staging_root(staging_dir)
    if not root.exists():
        root.mkdir(parents=True, exist_ok=True)

    remaining = sorted(p.name for p in root.iterdir() if p.name != ".gitkeep")
    file_count = 0
    total_bytes = 0
    for entry in root.iterdir():
        if entry.name == ".gitkeep":
            continue
        if entry.is_symlink():
            file_count += 1
        elif entry.is_file():
            file_count += 1
            total_bytes += entry.stat().st_size
        elif entry.is_dir():
            for dirpath, _dirnames, filenames in os.walk(entry, followlinks=False):
                for fname in filenames:
                    fp = Path(dirpath) / fname
                    file_count += 1
                    if not fp.is_symlink():
                        total_bytes += fp.stat().st_size

    batch_paused = False
    if db is not None:
        batch_paused = db.exec(select(BatchJob).where(BatchJob.status == "paused_cleanup")).first() is not None

    return StagingStatus(
        staging_dir=str(root),
        is_empty=len(remaining) == 0,
        file_count=file_count,
        total_bytes=total_bytes,
        batch_paused=batch_paused,
        remaining_entries=remaining,
    )


def _unlink_symlink_safely(link: Path) -> None:
    if os.path.islink(link) and os.path.isdir(link):
        os.rmdir(link)
    else:
        os.unlink(link)


def _clear_staging_once(root: Path) -> list[str]:
    errors: list[str] = []
    for child in list(root.iterdir()):
        try:
            if child.is_symlink():
                _unlink_symlink_safely(child)
            elif child.is_file():
                try:
                    os.chmod(child, stat.S_IWRITE | stat.S_IREAD)
                except OSError:
                    pass
                os.unlink(child)
            elif child.is_dir():
                for dirpath, dirnames, filenames in os.walk(child, topdown=False, followlinks=False):
                    for fname in filenames:
                        fp = Path(dirpath) / fname
                        if fp.is_symlink():
                            _unlink_symlink_safely(fp)
                        else:
                            try:
                                os.chmod(fp, stat.S_IWRITE | stat.S_IREAD)
                            except OSError:
                                pass
                            os.unlink(fp)
                    for dname in dirnames:
                        dp = Path(dirpath) / dname
                        if dp.is_symlink():
                            _unlink_symlink_safely(dp)
                        else:
                            try:
                                os.chmod(dp, stat.S_IWRITE | stat.S_IREAD)
                            except OSError:
                                pass
                            os.rmdir(dp)
                try:
                    os.chmod(child, stat.S_IWRITE | stat.S_IREAD)
                except OSError:
                    pass
                os.rmdir(child)
        except (PermissionError, OSError) as exc:
            errors.append(f"{child.name}: {exc}")
    return errors


def pause_cleanup_and_verify_empty(
    batch_id: str | None,
    staging_dir: Path | None,
    db: Session | None = None,
    *,
    retry_attempts: int = 3,
    retry_wait_seconds: float = 0.05,
) -> StagingGateResult:
    root = _validate_staging_root(staging_dir)

    if batch_id is not None and db is not None:
        job = db.get(BatchJob, batch_id)
        if job is not None:
            job.status = "paused_cleanup"
            job.staging_cleared = False
            db.commit()

    if not root.exists():
        root.mkdir(parents=True, exist_ok=True)

    errors: list[str] = []
    attempts = max(1, retry_attempts)
    for idx in range(attempts):
        errors = _clear_staging_once(root)
        if not any(root.iterdir()):
            break
        if idx + 1 < attempts and retry_wait_seconds > 0:
            time.sleep(retry_wait_seconds)

    remaining = sorted(p.name for p in root.iterdir())
    is_empty = len(remaining) == 0
    batch_status = "completed" if is_empty else "paused_cleanup"

    if db is not None:
        now = _utcnow()
        if batch_id is not None:
            job = db.get(BatchJob, batch_id)
            if job is not None:
                if is_empty:
                    job.staging_cleared = True
                    job.status = "completed"
                    job.finished_at = now
                else:
                    job.staging_cleared = False
                    job.status = "paused_cleanup"
                batch_status = job.status
                db.commit()
        elif is_empty:
            paused_jobs = list(db.exec(select(BatchJob).where(BatchJob.status == "paused_cleanup")).all())
            for pj in paused_jobs:
                pj.staging_cleared = True
                pj.status = "completed"
                pj.finished_at = now
            if paused_jobs:
                db.commit()

    return StagingGateResult(
        batch_id=batch_id,
        staging_dir=str(root),
        is_empty=is_empty,
        staging_cleared=is_empty,
        batch_status=batch_status,
        remaining_files=remaining,
        errors=errors,
    )
