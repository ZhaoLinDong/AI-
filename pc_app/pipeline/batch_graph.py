from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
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

from pc_app.db import BatchItem, BatchJob, Dataset, FailureLog, Paper, PaperDataset
from pc_app.pipeline.acquirers import (
    DEFAULT_HF_BENCHMARK_REPOS,
    AcquireArtifact,
    CapacityOverflowError,
    DownloadProgress,
    RestrictedSourceError,
    SizeProbeResult,
    VerificationResult,
    _check_restricted_source,
    execute_code_build,
    execute_direct_download,
    probe_remote_size,
    verify_checkpoint,
)
from pc_app.pipeline.ai_extractor import StructuredAIClient
from pc_app.pipeline.doc_sync import DocSyncPublishError, publish_dataset, render_and_publish
from shared.config import DEFAULT_MAX_BATCH_BYTES, ProxyConfig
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
请根据输入的待下载数据集元信息，严格按照 BatchExecutionPlan JSON Schema 输出批次执行计划。
路由硬规则：
1. Zenodo / Figshare / Dryad / Dataverse / OSF / Mendeley 等学术数据仓库落地页或 DOI 链接 → branch_type="direct_download", download_tool="datahugger"；
2. drive.google.com 链接 → branch_type="direct_download", download_tool="gdown"；
3. huggingface.co/datasets/ 链接 → branch_type="direct_download", download_tool="huggingface_hub"；
4. 直接指向 .csv/.zip/.tar.gz/.npz/GitHub Raw 或 UCI 详情页直链 → branch_type="direct_download", download_tool="httpx"；
5. 凡指向 Git 代码仓库根目录（如 github.com/owner/repo 或 gitlab.com/owner/repo 或 .git），即使输入中 acquisition_type 标注为 direct_download，也必须强制规划为 branch_type="code_build", download_tool="gitpython"；
6. 严禁篡改或编造输入清单之外的 source_url 与 dataset_id，必须原样保留每个数据集的 access_url 作为 source_url；
7. expected_extensions 默认保留常见数据后缀列表 [".csv", ".zip", ".tar.gz", ".gz", ".xlsx", ".xls", ".json", ".txt", ".parquet", ".npz", ".h5", ".ts"]，避免误拒合法归档或表格文件。"""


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
    max_batch_bytes: int = DEFAULT_MAX_BATCH_BYTES
    batch_paused: bool
    can_start: bool = False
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
    max_batch_bytes: int
    staged_bytes: int
    deferred_ids: list[int]
    probe_action: str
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
    deferred_ids: list[int] = Field(default_factory=list)
    staged_bytes: int = 0
    max_batch_bytes: int = DEFAULT_MAX_BATCH_BYTES
    staging_cleared: bool
    gate_blocked: bool = False
    pending_doc_sync: bool = False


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
        if task.slug != src.slug or task.target_mirror_dir != f"/ts_dataset_mirror/datasets/{src.slug}/":
            raise BatchPlanningError(f"数据集 {src.name} 的规划目录与登记标识不一致")
        if task.source_url.strip() != src.access_url.strip():
            raise BatchPlanningError(
                f"数据集 {src.name} 的 source_url ({task.source_url}) 与输入清单 ({src.access_url}) 不一致，疑似编造"
            )
        if task.branch_type == "direct_download" and _BARE_GIT_REPO_RE.match(task.source_url):
            raise BatchPlanningConflictError(
                f"数据集 {src.name} 链接 {task.source_url} 指向裸 Git 代码仓库，不应规划为 direct_download，请改走 code_build"
            )


def _plan_single_chunk(
    batch_id: str,
    datasets: list[DatasetDTO],
    ai_client: StructuredAIClient,
    *,
    max_retries: int,
    retry_wait_seconds: float,
) -> BatchExecutionPlan:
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


def plan_batch_tasks(
    batch_id: str,
    datasets: list[DatasetDTO],
    ai_client: StructuredAIClient,
    *,
    max_retries: int = 3,
    retry_wait_seconds: float = 0.5,
    chunk_size: int = 8,
    on_progress: Callable[[str], None] | None = None,
) -> BatchExecutionPlan:
    if not datasets:
        raise BatchPlanningError("批次待下载数据集列表不能为空")

    seen_ids: set[int] = set()
    for ds in datasets:
        if ds.dataset_id in seen_ids:
            raise BatchPlanningConflictError(f"批次内存在重复 dataset_id={ds.dataset_id}")
        seen_ids.add(ds.dataset_id)
        if not ds.access_url.strip():
            raise BatchPlanningError(f"数据集 {ds.name} (id={ds.dataset_id}) 缺失 access_url，禁止编造链接，请人工补全")

    step = max(1, chunk_size)
    if len(datasets) <= step:
        return _plan_single_chunk(
            batch_id,
            datasets,
            ai_client,
            max_retries=max_retries,
            retry_wait_seconds=retry_wait_seconds,
        )

    all_tasks: list[BatchTaskPlanItem] = []
    total = len(datasets)
    total_chunks = (total + step - 1) // step
    for chunk_idx in range(total_chunks):
        chunk = datasets[chunk_idx * step : (chunk_idx + 1) * step]
        if on_progress is not None:
            on_progress(
                f"正在分段规划批次 {batch_id}（第 {chunk_idx + 1}/{total_chunks} 组，共 {len(chunk)} 份 / 总计 {total} 份）..."
            )
        chunk_plan = _plan_single_chunk(
            batch_id,
            chunk,
            ai_client,
            max_retries=max_retries,
            retry_wait_seconds=retry_wait_seconds,
        )
        all_tasks.extend(chunk_plan.tasks)
    return BatchExecutionPlan(batch_id=batch_id, tasks=all_tasks)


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
    if state.get("batch_paused"):
        return {"batch_paused": True}
    tasks = (state.get("plan") or {}).get("tasks") or []
    next_idx = state.get("current_index", 0) + 1
    if next_idx < len(tasks):
        return {
            "current_index": next_idx,
            "retry_count": 0,
            "last_error": "",
            "current_artifact": None,
            "probe_action": "proceed",
        }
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
    probe_fn: Callable[[BatchGraphState], dict[str, Any]] | None = None,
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
    builder.add_node("probe_capacity", probe_fn or _default_passthrough)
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
    builder.add_edge("plan_batch", "probe_capacity")

    builder.add_conditional_edges(
        "probe_capacity",
        lambda state: state.get("probe_action", "proceed"),
        {"proceed": "route_branch", "fail": "record_failure", "defer": "advance_or_pause"},
    )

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
        if state.get("probe_action") == "defer":
            return "defer"
        if state.get("last_error"):
            return "retry" if state.get("retry_count", 0) < 3 else "fail"
        return "ok"

    builder.add_conditional_edges(
        "verify_checkpoint", _after_verify,
        {"retry": "route_branch", "fail": "record_failure", "ok": "push_via_openlist",
         "defer": "advance_or_pause"},
    )
    builder.add_edge("record_failure", "advance_or_pause")
    builder.add_edge("push_via_openlist", "advance_or_pause")
    builder.add_conditional_edges(
        "advance_or_pause",
        lambda state: "pause" if state.get("batch_paused") else "next",
        {"next": "probe_capacity", "pause": "pause_and_cleanup"},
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


_TASK_DIR = re.compile(r"item-[0-9]+-[a-f0-9]{16}")


def task_staging_dir(root: Path, dataset_id: int, source_url: str) -> Path:
    """同一数据集更换来源后必须使用独立目录，不得复用旧文件。"""
    key = hashlib.sha256(source_url.strip().encode()).hexdigest()[:16]
    return root / f"item-{dataset_id}-{key}"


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
    size_prober: Callable[[BatchTaskPlanItem, ProxyConfig | None], SizeProbeResult] | None = None,
    max_batch_bytes: int = DEFAULT_MAX_BATCH_BYTES,
    builder_python: str | None = None,
    upload_retry_wait_seconds: float = 0.0,
    remote_root: str = "/ts_dataset_mirror",
    on_stage: Callable[[str, str, str], None] | None = None,
    on_download_progress: Callable[[DownloadProgress], None] | None = None,
) -> BatchRunSummary:
    def _emit(node_id: str, status: str, detail: str = "") -> None:
        if on_stage is not None:
            on_stage(node_id, status, detail)

    max_batch_bytes = min(max_batch_bytes, DEFAULT_MAX_BATCH_BYTES)
    staging_dir = _validate_staging_root(staging_dir)
    staging_dir.mkdir(parents=True, exist_ok=True)
    thread_id = f"lg_{batch_id}"

    _emit("check_gate", "active", f"检查暂存目录：{staging_dir}")
    if not get_staging_status(staging_dir).can_start:
        _emit("check_gate", "failed", "暂存目录有未知文件，请先核对")
        return BatchRunSummary(
            batch_id=batch_id,
            thread_id=thread_id,
            status="blocked",
            succeeded_ids=[],
            failed_ids=[],
            deferred_ids=[],
            staged_bytes=0,
            max_batch_bytes=max_batch_bytes,
            staging_cleared=False,
            gate_blocked=True,
        )
    _emit("check_gate", "completed", "已核对暂存目录，按可用空间逐项处理")

    if not dataset_ids or len(dataset_ids) != len(set(dataset_ids)):
        raise BatchPlanningError("候选数据集 ID 不能为空或重复")
    ds_rows: list[Dataset] = []
    paper_repo_urls_by_dataset: dict[int, list[str]] = {}
    for ds_id in dataset_ids:
        ds = db.get(Dataset, ds_id)
        if ds is None:
            raise ValueError(f"数据集不存在: dataset_id={ds_id}")
        ds_rows.append(ds)
        links = list(db.exec(select(PaperDataset).where(PaperDataset.dataset_id == ds_id)).all())
        repos: list[str] = []
        for lk in links:
            paper_row = db.get(Paper, lk.paper_id)
            if paper_row is not None and (paper_row.repo_url or "").strip():
                url_clean = paper_row.repo_url.strip()
                if url_clean not in repos:
                    repos.append(url_clean)
        paper_repo_urls_by_dataset[ds_id] = repos
    ds_dtos = [_dataset_to_dto(d) for d in ds_rows]

    job = db.get(BatchJob, batch_id)
    if job is None:
        job = BatchJob(
            batch_id=batch_id,
            thread_id=thread_id,
            target_size=len(ds_rows),
            max_batch_bytes=max_batch_bytes,
            staged_bytes=0,
            status="planning",
            staging_cleared=False,
        )
        db.add(job)
        db.commit()
    else:
        job.max_batch_bytes = max_batch_bytes
        job.staged_bytes = 0
        db.commit()

    verify_runner = verifier or verify_checkpoint
    if size_prober is not None:
        probe_runner = size_prober
    elif direct_downloader is not None or code_builder is not None:
        def _offline_probe(item: BatchTaskPlanItem, _proxy: ProxyConfig | None) -> SizeProbeResult:
            return SizeProbeResult(
                estimated_bytes=None,
                resolved_url=item.source_url,
                restricted_reason=_check_restricted_source(item.source_url),
            )
        probe_runner = _offline_probe
    else:
        probe_runner = probe_remote_size

    def _plan_node(_state: BatchGraphState) -> dict[str, Any]:
        _emit("plan_batch", "active", f"独立 AI 会话规划批次 {batch_id}（候选 {len(ds_dtos)} 份，本地暂存上限 {max_batch_bytes / (1024**3):.2f} GB）...")
        tasks: list[dict[str, Any]] = []
        item_map: dict[int, int] = {}

        def plan_group(group: list[DatasetDTO]) -> None:
            try:
                plan = plan_batch_tasks(batch_id, group, ai_client, retry_wait_seconds=0.0)
            except Exception as exc:
                # 局部契约错误二分定位。服务整体不可用时不为每一项重复请求。
                if len(group) > 1 and isinstance(exc, BatchPlanningError):
                    middle = len(group) // 2
                    plan_group(group[:middle])
                    plan_group(group[middle:])
                    return
                for ds in group:
                    tasks.append({"dataset_id": ds.dataset_id, "slug": ds.slug,
                                  "branch_type": "code_build" if ds.acquisition_type == "code_build" else "direct_download",
                                  "planning_error": sanitize_error_reason(f"规划失败：{exc}")})
                return
            by_id = {t.dataset_id: t for t in plan.tasks}
            tasks.extend(by_id[ds.dataset_id].model_dump() for ds in group)

        for start in range(0, len(ds_dtos), 8):
            _emit("plan_batch", "active", f"规划第 {start + 1} 至 {min(start + 8, len(ds_dtos))} 项")
            plan_group(ds_dtos[start:start + 8])
        for task in tasks:
            item = BatchItem(batch_id=batch_id, dataset_id=task["dataset_id"], branch_type=task["branch_type"])
            db.add(item)
            db.flush()
            assert item.item_id is not None
            item_map[task["dataset_id"]] = item.item_id
        batch_row = db.get(BatchJob, batch_id)
        assert batch_row is not None
        batch_row.status = "running"
        batch_row.max_batch_bytes = max_batch_bytes
        db.commit()
        _emit("plan_batch", "completed", f"批次 {batch_id} 规划完成，共 {len(tasks)} 个检查点")
        return {
            "plan": {"batch_id": batch_id, "tasks": tasks},
            "item_ids": item_map,
            "current_index": 0,
            "retry_count": 0,
            "last_error": "",
            "max_batch_bytes": max_batch_bytes,
            "staged_bytes": 0,
            "deferred_ids": [],
            "succeeded_ids": [],
            "failed_ids": [],
            "probe_action": "proceed",
            "batch_paused": False,
        }

    def _current_task(state: BatchGraphState) -> BatchTaskPlanItem:
        tasks = (state.get("plan") or {}).get("tasks") or []
        return BatchTaskPlanItem.model_validate(tasks[state.get("current_index", 0)])

    def _slot(task: BatchTaskPlanItem) -> Path:
        return task_staging_dir(staging_dir, task.dataset_id, task.source_url)

    def _measure() -> int:
        used = get_staging_status(staging_dir).total_bytes
        row = db.get(BatchJob, batch_id)
        assert row is not None
        if row.staged_bytes != used:
            row.staged_bytes = used
            db.commit()
        return used

    def _release(task: BatchTaskPlanItem) -> int:
        slot = _slot(task)
        if slot.exists() and not slot.is_symlink() and slot.resolve().parent == staging_dir:
            try:
                shutil.rmtree(slot)
            except OSError as exc:
                _emit("pause_and_cleanup", "failed", f"{task.slug} 未能完全释放暂存：{exc}")
        return _measure()

    def _defer(state: BatchGraphState, task: BatchTaskPlanItem) -> dict[str, Any]:
        _emit("probe_capacity", "completed", f"{task.slug} 剩余空间不足，保留待下载状态，继续检查下一项")
        return {"probe_action": "defer", "last_error": "", "current_artifact": None,
                "deferred_ids": [*state.get("deferred_ids", []), task.dataset_id]}

    def _terminal_error(reason: str) -> dict[str, Any]:
        return {"probe_action": "fail", "retry_count": 3, "last_error": sanitize_error_reason(reason),
                "current_artifact": None}

    def _probe_node(state: BatchGraphState) -> dict[str, Any]:
        entry = state["plan"]["tasks"][state["current_index"]]
        if entry.get("planning_error"):
            return _terminal_error(entry["planning_error"])
        task = _current_task(state)
        slot = _slot(task)
        used = _measure()
        _emit("probe_capacity", "active", f"检查 {task.slug}，本地暂存已用 {used} / {max_batch_bytes} B")
        # 上传失败或断电后只复用本库记录过、路径与源均匹配的文件，仍需重新计算 SHA-256。
        if slot.is_dir():
            old = db.exec(select(BatchItem).where(
                BatchItem.dataset_id == task.dataset_id, BatchItem.staged_artifact.is_not(None)
            ).order_by(BatchItem.item_id.desc())).first()
            if old is not None:
                try:
                    saved = json.loads(old.staged_artifact)
                    file = Path(saved["local_path"])
                except (ValueError, TypeError, KeyError):
                    return _terminal_error(f"{task.slug} 暂存记录损坏，请核对后重试")
                if file.is_file() and file.resolve().is_relative_to(slot):
                    return {"probe_action": "proceed", "current_artifact": saved,
                            "staged_bytes": used - get_staging_status(slot).total_bytes}
            # 只有专用下载断点允许续传，不能删除来源不明的旧文件。
            if not all(p.name.endswith(".part") for p in slot.rglob("*") if p.is_file()):
                return _terminal_error(f"{task.slug} 有未确认的旧产物，已保留待核对")
            used -= get_staging_status(slot).total_bytes

        try:
            probe = probe_runner(task, proxy_cfg)
        except Exception as exc:
            _emit("probe_capacity", "failed", f"{task.slug} 探测失败：{exc}")
            return _terminal_error(f"容量探测失败：{exc}")
        if probe.restricted_reason:
            return _terminal_error(probe.restricted_reason)
        est = probe.estimated_bytes
        if est is not None and est > max_batch_bytes:
            return _terminal_error(f"单份预估体积 {est} B 超过本地暂存上限 {max_batch_bytes} B")
        if used >= max_batch_bytes or (est is not None and est + used > max_batch_bytes):
            return _defer(state, task)
        _emit("probe_capacity", "completed", f"{task.slug} 可用暂存空间 {max_batch_bytes - used} B")
        return {"probe_action": "proceed", "staged_bytes": used, "last_error": "", "current_artifact": None}

    def _run_acquire(state: BatchGraphState, branch: str) -> dict[str, Any]:
        task = _current_task(state)
        slot = _slot(task)
        if state.get("current_artifact") and not state.get("last_error"):
            _emit("route_branch", "completed", f"{task.slug} 已暂存，重新校验后直接上传")
            return {}
        remaining = max_batch_bytes - state["staged_bytes"]
        node = "exec_code_build" if branch == "code_build" else "exec_download"
        attempt = state.get("retry_count", 0) + 1
        _emit("route_branch", "completed", f"分流至 {branch}：{task.slug}")
        _emit(node, "active", f"正在获取数据集：{task.slug}（第 {attempt} 次尝试）")
        try:
            slot.mkdir(exist_ok=True)
            if branch == "code_build":
                if code_builder is not None:
                    artifact = code_builder(task, slot, proxy_cfg, ai_client)
                else:
                    artifact = execute_code_build(task, slot, proxy_cfg, ai_client,
                                                  python_executable=builder_python, max_bytes=remaining)
            elif direct_downloader is not None:
                artifact = direct_downloader(task, slot, proxy_cfg)
            else:
                artifact = execute_direct_download(
                    task, slot, proxy_cfg, max_bytes=remaining, ai_client=ai_client,
                    fallback_repo_urls=paper_repo_urls_by_dataset.get(task.dataset_id, []),
                    hf_benchmark_repos=list(DEFAULT_HF_BENCHMARK_REPOS), on_progress=on_download_progress,
                )
            if artifact.dataset_id != task.dataset_id or artifact.slug != task.slug:
                raise ValueError("产物与当前任务标识不匹配")
            if not artifact.local_path.resolve().is_relative_to(slot):
                raise ValueError("产物路径超出当前任务暂存目录")
            if get_staging_status(slot).total_bytes > remaining:
                raise CapacityOverflowError(f"产物和工作文件超过剩余暂存空间 {remaining} B")
            _emit(node, "completed", f"本地产物已就绪：{task.slug}")
            return {"current_artifact": artifact.model_dump(mode="json"), "last_error": ""}
        except CapacityOverflowError as exc:
            _release(task)
            if state["staged_bytes"]:
                return _defer(state, task)
            return _terminal_error(f"单份数据集超出本地暂存上限：{exc}")
        except RestrictedSourceError as exc:
            _release(task)
            return _terminal_error(str(exc))
        except Exception as exc:
            # Zenodo 已传输的部分保留供下次 Range 续传，仍计入其他任务的可用空间。
            if not (task.download_tool == "datahugger" and any(slot.rglob("*.part"))):
                _release(task)
            reason = sanitize_error_reason(exc)
            _emit(node, "failed", f"{task.slug} 第 {attempt} 次尝试失败：{reason}")
            return {"current_artifact": None, "retry_count": attempt, "last_error": reason}

    def _verify_node(state: BatchGraphState) -> dict[str, Any]:
        if state.get("probe_action") == "defer" or state.get("last_error"):
            return {}
        task = _current_task(state)
        raw = state["current_artifact"]
        _emit("verify_checkpoint", "active", f"校验体积、SHA256 和扩展名：{task.slug}")
        try:
            artifact = AcquireArtifact.model_validate(raw)
            ver = verify_runner(artifact, task.expected_extensions)
            if not ver.passed:
                raise ValueError(ver.failure_reason)
            if raw.get("sha256") and raw["sha256"] != ver.sha256:
                raise ValueError("暂存文件 SHA256 已变化，禁止上传")
        except Exception as exc:
            _emit("verify_checkpoint", "failed", f"{task.slug} 校验失败：{exc}")
            if raw and raw.get("sha256"):
                return _terminal_error(str(exc))
            _release(task)
            return {"retry_count": state.get("retry_count", 0) + 1, "current_artifact": None,
                    "last_error": sanitize_error_reason(exc)}
        staged = {**raw, "target_mirror_dir": f"{remote_root.rstrip('/')}/datasets/{task.slug}",
                  "file_size": ver.file_size, "sha256": ver.sha256, "retry_count": state.get("retry_count", 0)}
        row = db.get(BatchItem, state["item_ids"][task.dataset_id])
        row.staged_artifact = json.dumps(staged, ensure_ascii=False)
        db.commit()
        used = _measure()
        _emit("verify_checkpoint", "completed", f"{task.slug} 校验通过，立即上传 {ver.file_size} B")
        return {"current_artifact": staged, "staged_bytes": used, "last_error": ""}

    # 每次成功发布均包含全量失败记录。网盘故障时先保留本地事务，收尾再补同步。
    pending_doc_sync = False

    def _record_failure(ds_id: int, item_id: int, reason: str, retries: int) -> None:
        nonlocal pending_doc_sync
        try:
            record_terminal_failure(
                dataset_id=ds_id, item_id=item_id, error_reason=reason, retry_count=retries,
                db=db, storage=storage, local_docs_dir=local_docs_dir, remote_root=remote_root,
            )
        except (StorageError, DocSyncPublishError, httpx.HTTPError, OSError) as exc:
            pending_doc_sync = True
            _emit("record_failure", "failed", f"失败记录已保存在本机，网盘待同步：{sanitize_error_reason(exc)}")
        else:
            pending_doc_sync = False
            _emit("record_failure", "failed", f"数据集 {ds_id} 获取失败，已同步失败记录：{reason}")

    def _push_node(state: BatchGraphState) -> dict[str, Any]:
        nonlocal pending_doc_sync
        art = state["current_artifact"]
        task = _current_task(state)
        ds_id = task.dataset_id
        local_path = Path(art["local_path"])
        item_id = state["item_ids"][ds_id]
        target = f"{art['target_mirror_dir']}/{local_path.name}"
        _emit("push_via_openlist", "active", f"正在上传 {task.slug} 并同步网盘清单")
        for attempt in range(1, 4):
            try:
                ds = db.get(Dataset, ds_id)
                item_row = db.get(BatchItem, item_id)
                assert ds is not None and item_row is not None
                now = _utcnow()
                ds.status = "downloaded"
                ds.mirror_path = target
                ds.file_size = int(art["file_size"])
                ds.sha256 = str(art["sha256"])
                ds.downloaded_at = ds.updated_at = now
                item_row.checkpoint_ok = True
                item_row.retry_count = int(art["retry_count"])
                item_row.executed_at = now
                for log in db.exec(select(FailureLog).where(
                    FailureLog.dataset_id == ds_id, FailureLog.resolved.is_(False)
                )):
                    log.resolved = True
                for saved in db.exec(select(BatchItem).where(
                    BatchItem.dataset_id == ds_id, BatchItem.staged_artifact.is_not(None)
                )):
                    saved.staged_artifact = None
                db.flush()
                publish_dataset(db, storage, ds_id, local_path, local_docs_dir, remote_root=remote_root)
                db.commit()
                break
            except Exception as exc:
                db.rollback()
                _emit("push_via_openlist", "failed", f"{task.slug} 第 {attempt} 次上传失败：{sanitize_error_reason(exc)}")
                if attempt == 3:
                    _record_failure(ds_id, item_id, f"网盘上传或清单强同步连续 3 次失败: {exc}", 3)
                    return {"failed_ids": [*state["failed_ids"], ds_id], "staged_bytes": _measure()}
                if upload_retry_wait_seconds:
                    time.sleep(upload_retry_wait_seconds)
        pending_doc_sync = False
        used = _release(task)
        _emit("push_via_openlist", "completed", f"已上传并同步清单：{task.slug}，当前暂存 {used} B")
        return {"succeeded_ids": [*state["succeeded_ids"], ds_id], "staged_bytes": used}

    def _failure_node(state: BatchGraphState) -> dict[str, Any]:
        ds_id = state["plan"]["tasks"][state["current_index"]]["dataset_id"]
        _record_failure(ds_id, state["item_ids"][ds_id], state.get("last_error", ""), state.get("retry_count", 3))
        return {"failed_ids": [*state.get("failed_ids", []), ds_id]}

    def _pause_node(state: BatchGraphState) -> dict[str, Any]:
        nonlocal pending_doc_sync
        if pending_doc_sync:
            try:
                render_and_publish(db, storage, local_docs_dir, remote_root=remote_root)
                pending_doc_sync = False
            except (StorageError, DocSyncPublishError, httpx.HTTPError, OSError) as exc:
                _emit("record_failure", "failed", f"网盘补同步失败，请保留暂存并检查网盘：{sanitize_error_reason(exc)}")
        final = get_staging_status(staging_dir)
        row = db.get(BatchJob, batch_id)
        assert row is not None
        row.staged_bytes = final.total_bytes
        row.staging_cleared = final.is_empty
        row.status = "completed"
        row.finished_at = _utcnow()
        db.commit()
        _emit("pause_and_cleanup", "completed", f"队列已结束，剩余暂存 {final.total_bytes} B")
        return {"batch_paused": False, "staged_bytes": final.total_bytes}

    with open_sqlite_checkpointer(checkpoint_db_path) as saver:
        graph = build_batch_graph(
            checkpointer=saver,
            gate_fn=lambda _: {"gate_blocked": False},
            plan_fn=_plan_node,
            probe_fn=_probe_node,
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
                "max_batch_bytes": max_batch_bytes,
            },
            config={
                "configurable": {"thread_id": thread_id},
                "recursion_limit": max(200, len(ds_dtos) * 20 + 60),
            },
        )

    batch_row = db.get(BatchJob, batch_id)
    assert batch_row is not None
    return BatchRunSummary(
        batch_id=batch_id,
        thread_id=thread_id,
        status=batch_row.status,
        succeeded_ids=list(final_state.get("succeeded_ids") or []),
        failed_ids=list(final_state.get("failed_ids") or []),
        deferred_ids=list(final_state.get("deferred_ids") or []),
        staged_bytes=int(final_state.get("staged_bytes", batch_row.staged_bytes)),
        max_batch_bytes=max_batch_bytes,
        staging_cleared=bool(batch_row.staging_cleared),
        gate_blocked=bool(final_state.get("gate_blocked", False)),
        pending_doc_sync=pending_doc_sync,
    )


def release_interrupted_batch(db: Session, batch_id: str) -> None:
    """后台任务异常退出时释放执行锁，保留已提交的检查点和暂存文件。"""
    db.rollback()
    job = db.get(BatchJob, batch_id)
    if job is not None and job.status in ("planning", "running"):
        job.status = "failed"
        job.finished_at = _utcnow()
        db.commit()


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

    can_start = all(
        _TASK_DIR.fullmatch(name) and (root / name).is_dir()
        and not (root / name).is_symlink() and (root / name).resolve().parent == root
        for name in remaining
    )
    return StagingStatus(
        can_start=can_start,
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
