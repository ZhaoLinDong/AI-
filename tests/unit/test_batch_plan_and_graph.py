"""T4.1 plan_batch 独立规划会话与 LangGraph 状态图 + SqliteSaver 骨架测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：复杂流程/状态机核心编排底座（目标 22+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, TypeVar

import httpx
import pytest
from pydantic import BaseModel

from pc_app.pipeline.batch_graph import (
    BatchPlanningConflictError,
    BatchPlanningError,
    BatchPlanningTimeoutError,
    build_batch_graph,
    export_graph_dag_json,
    open_sqlite_checkpointer,
    plan_batch_tasks,
)
from shared.schemas import DatasetDTO

T = TypeVar("T", bound=BaseModel)


class _FakeAI:
    def __init__(self, responses: list[Any]) -> None:
        self._responses = list(responses)
        self.calls: list[list[dict[str, str]]] = []

    def create(
        self,
        *,
        response_model: type[T],
        messages: list[dict[str, str]],
        max_retries: int = 3,
        temperature: float = 0.0,
    ) -> T:
        self.calls.append(list(messages))
        nxt = self._responses.pop(0)
        if isinstance(nxt, BaseException):
            raise nxt
        if isinstance(nxt, str):
            return response_model.model_validate_json(nxt)
        return response_model.model_validate(nxt)


def _ds(
    dataset_id: int,
    slug: str,
    name: str,
    *,
    acquisition_type: str = "direct_download",
    access_url: str = "https://raw.githubusercontent.com/org/repo/main/data.csv",
) -> DatasetDTO:
    return DatasetDTO(
        dataset_id=dataset_id,
        slug=slug,
        name=name,
        acquisition_type=acquisition_type,  # type: ignore[arg-type]
        access_url=access_url,
        access_method="测试获取方式",
        status="pending",
    )


def _five_datasets() -> list[DatasetDTO]:
    return [
        _ds(1, "etth1", "ETTh1", access_url="https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETTh1.csv"),
        _ds(2, "weather", "Weather", access_url="https://drive.google.com/uc?id=12345678"),
        _ds(3, "traffic", "Traffic", access_url="https://huggingface.co/datasets/thuml/traffic"),
        _ds(4, "pems08", "PEMS08", acquisition_type="code_build", access_url="https://github.com/wanhuaiyu/ASTGCN.git"),
        _ds(5, "solar", "Solar", access_url="https://zenodo.org/record/12345/files/solar.zip"),
    ]


def _five_plan_payload(batch_id: str = "batch_1") -> dict[str, Any]:
    return {
        "batch_id": batch_id,
        "tasks": [
            {
                "dataset_id": 1, "slug": "etth1", "branch_type": "direct_download",
                "source_url": "https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETTh1.csv",
                "download_tool": "httpx", "target_mirror_dir": "/ts_dataset_mirror/datasets/etth1/",
                "plan_rationale": "GitHub Raw 直链使用 httpx",
            },
            {
                "dataset_id": 2, "slug": "weather", "branch_type": "direct_download",
                "source_url": "https://drive.google.com/uc?id=12345678",
                "download_tool": "gdown", "target_mirror_dir": "/ts_dataset_mirror/datasets/weather/",
                "plan_rationale": "Google Drive 使用 gdown",
            },
            {
                "dataset_id": 3, "slug": "traffic", "branch_type": "direct_download",
                "source_url": "https://huggingface.co/datasets/thuml/traffic",
                "download_tool": "huggingface_hub", "target_mirror_dir": "/ts_dataset_mirror/datasets/traffic/",
                "plan_rationale": "HuggingFace 使用 huggingface_hub",
            },
            {
                "dataset_id": 4, "slug": "pems08", "branch_type": "code_build",
                "source_url": "https://github.com/wanhuaiyu/ASTGCN.git",
                "download_tool": "gitpython", "target_mirror_dir": "/ts_dataset_mirror/datasets/pems08/",
                "plan_rationale": "Git 仓库走代码构建分支",
            },
            {
                "dataset_id": 5, "slug": "solar", "branch_type": "direct_download",
                "source_url": "https://zenodo.org/record/12345/files/solar.zip",
                "download_tool": "httpx", "target_mirror_dir": "/ts_dataset_mirror/datasets/solar/",
                "plan_rationale": "Zenodo 直链使用 httpx",
            },
        ],
    }


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：5 份双分支规划、LangGraph 拓扑导出 Dagre JSON、SqliteSaver 持久化
# ---------------------------------------------------------------------------


def test_tc_t41_ep_001_plan_batch_maps_5_datasets_across_all_4_tools_isolated() -> None:
    """TC-T41-EP-001 [EP/正常输入] 独立零历史会话将 5 份数据集精准规划为 httpx/gdown/HF/gitpython 双分支。"""
    fake_ai = _FakeAI([_five_plan_payload("batch_1")])
    plan = plan_batch_tasks("batch_1", _five_datasets(), fake_ai, retry_wait_seconds=0.0)

    assert len(fake_ai.calls) == 1 and len(fake_ai.calls[0]) == 2
    assert len(plan.tasks) == 5
    tools = {t.slug: (t.branch_type, t.download_tool) for t in plan.tasks}
    assert tools["etth1"] == ("direct_download", "httpx")
    assert tools["weather"] == ("direct_download", "gdown")
    assert tools["traffic"] == ("direct_download", "huggingface_hub")
    assert tools["pems08"] == ("code_build", "gitpython")


def test_tc_t41_ep_002_langgraph_exports_dagre_compatible_nodes_and_edges() -> None:
    """TC-T41-EP-002 [EP/正常输入] LangGraph StateGraph 导出节点与边 JSON 可直接供前端 Dagre.js 渲染。"""
    graph = build_batch_graph()
    dag = export_graph_dag_json(graph)

    node_ids = {n["id"] for n in dag["nodes"]}
    for required in (
        "check_gate",
        "plan_batch",
        "exec_download",
        "exec_code_build",
        "verify_checkpoint",
        "record_failure",
        "push_via_openlist",
        "pause_and_cleanup",
        "verify_staging_empty",
    ):
        assert required in node_ids
    assert len(dag["edges"]) >= 10


# ---------------------------------------------------------------------------
# 2. [边界值分析 BVA] 批次数量边界 0 / 1 / 5 / 6
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("count", "should_pass"), [(0, False), (1, True), (5, True), (6, True)])
def test_tc_t41_bva_001_batch_dataset_count_boundaries(count: int, should_pass: bool) -> None:
    """TC-T41-BVA-001 [BVA/边界] 动态容量模式下批次输入数量 0 拒绝，1/5/6 份均放行规划。"""
    datasets = [_ds(i + 1, f"d{i+1}", f"D{i+1}") for i in range(count)]
    tasks_payload = {
        "batch_id": "b_bva",
        "tasks": [
            {
                "dataset_id": d.dataset_id, "slug": d.slug, "branch_type": "direct_download",
                "source_url": d.access_url, "download_tool": "httpx",
                "target_mirror_dir": f"/ts_dataset_mirror/datasets/{d.slug}/", "plan_rationale": "ok",
            }
            for d in datasets
        ],
    }
    fake_ai = _FakeAI([tasks_payload] * 3)
    if should_pass:
        plan = plan_batch_tasks("b_bva", datasets, fake_ai, retry_wait_seconds=0.0)
        assert len(plan.tasks) == count
    else:
        with pytest.raises(BatchPlanningError):
            plan_batch_tasks("b_bva", datasets, fake_ai, retry_wait_seconds=0.0)


# ---------------------------------------------------------------------------
# 3. [信息缺失] EP：缺失 access_url 拒绝规划绝不编造链接；模型编造未提供 URL 被拦截
# ---------------------------------------------------------------------------


def test_tc_t41_ep_003_missing_access_url_blocked_before_ai_call() -> None:
    """TC-T41-EP-003 [EP/信息缺失] 数据集缺少 access_url 时零 AI 调用直接拒绝，绝不捏造下载地址。"""
    fake_ai = _FakeAI([])
    with pytest.raises(BatchPlanningError, match="access_url"):
        plan_batch_tasks("b_miss", [_ds(1, "no_url", "NoUrl", access_url="")], fake_ai)
    assert fake_ai.calls == []


def test_tc_t41_eg_001_model_hallucinated_source_url_blocked() -> None:
    """TC-T41-EG-001 [EG/信息缺失] 模型篡改/编造未在输入清单中出现的 source_url 被确定性校验拦截。"""
    ds = _ds(1, "etth1", "ETTh1", access_url="https://raw.githubusercontent.com/org/repo/main/ETTh1.csv")
    bad_plan = {
        "batch_id": "b1",
        "tasks": [
            {
                "dataset_id": 1, "slug": "etth1", "branch_type": "direct_download",
                "source_url": "https://invented-mirror.org/ETTh1.csv",  # 编造 URL
                "download_tool": "httpx", "target_mirror_dir": "/ts_dataset_mirror/datasets/etth1/",
                "plan_rationale": "hallucinated",
            }
        ],
    }
    fake_ai = _FakeAI([bad_plan, bad_plan, bad_plan])
    with pytest.raises(BatchPlanningError, match="source_url"):
        plan_batch_tasks("b1", [ds], fake_ai, max_retries=3, retry_wait_seconds=0.0)


# ---------------------------------------------------------------------------
# 4. [信息矛盾] DT 判定表：重复 dataset_id 入批；裸 Git 仓库错标 direct_download 分支冲突
# ---------------------------------------------------------------------------


def test_tc_t41_dt_001_duplicate_dataset_id_in_batch_raises_conflict() -> None:
    """TC-T41-DT-001 [DT/信息矛盾] 同一批次传入重复 dataset_id 直接抛出 BatchPlanningConflictError。"""
    fake_ai = _FakeAI([])
    with pytest.raises(BatchPlanningConflictError, match="重复"):
        plan_batch_tasks("b_dup", [_ds(1, "a", "A"), _ds(1, "a", "A")], fake_ai)
    assert fake_ai.calls == []


def test_tc_t41_dt_002_bare_git_repo_planned_as_direct_download_flags_conflict() -> None:
    """TC-T41-DT-002 [DT/信息矛盾] 裸 Git 代码仓库被错误规划为 direct_download 时拦截报分支冲突。"""
    git_ds = _ds(1, "astgcn", "ASTGCN", acquisition_type="direct_download", access_url="https://github.com/wanhuaiyu/ASTGCN")
    wrong_branch_plan = {
        "batch_id": "b_conf",
        "tasks": [
            {
                "dataset_id": 1, "slug": "astgcn", "branch_type": "direct_download",
                "source_url": "https://github.com/wanhuaiyu/ASTGCN", "download_tool": "httpx",
                "target_mirror_dir": "/ts_dataset_mirror/datasets/astgcn/", "plan_rationale": "wrong",
            }
        ],
    }
    fake_ai = _FakeAI([wrong_branch_plan] * 3)
    with pytest.raises(BatchPlanningConflictError, match="code_build"):
        plan_batch_tasks("b_conf", [git_ds], fake_ai, max_retries=3, retry_wait_seconds=0.0)


# ---------------------------------------------------------------------------
# 5. [异常输出] EG 错误推测：非法 slug、越界 mirror_dir、未知工具触发纠错与超限拦截
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_override",
    [
        {"slug": "-BAD/SLUG"},
        {"target_mirror_dir": "/etc/passwd/"},
        {"download_tool": "curl_shell"},
    ],
)
def test_tc_t41_eg_002_malformed_plan_item_intercepted_and_corrected(bad_override: dict[str, Any]) -> None:
    """TC-T41-EG-002 [EG/异常输出] 首轮返回非法 slug/越界网盘路径/未知工具被拦截并重试修正成功。"""
    ds = _ds(1, "etth1", "ETTh1")
    good_task = {
        "dataset_id": 1, "slug": "etth1", "branch_type": "direct_download",
        "source_url": ds.access_url, "download_tool": "httpx",
        "target_mirror_dir": "/ts_dataset_mirror/datasets/etth1/", "plan_rationale": "ok",
    }
    bad_task = {**good_task, **bad_override}
    fake_ai = _FakeAI([{"batch_id": "b1", "tasks": [bad_task]}, {"batch_id": "b1", "tasks": [good_task]}])

    plan = plan_batch_tasks("b1", [ds], fake_ai, max_retries=3, retry_wait_seconds=0.0)
    assert len(fake_ai.calls) == 2
    assert plan.tasks[0].slug == "etth1"


# ---------------------------------------------------------------------------
# 6. [服务超时 & 状态转换 ST] LLM 超时重试回退 + SqliteSaver 断点中断恢复
# ---------------------------------------------------------------------------


def test_tc_t41_st_001_plan_batch_timeout_retries_and_raises_timeout_error() -> None:
    """TC-T41-ST-001 [ST/服务超时] 模拟范围：FakeAI 连续 3 次抛 ReadTimeout，不触及真实大模型。"""
    fake_ai = _FakeAI([httpx.ReadTimeout("t1"), httpx.ReadTimeout("t2"), httpx.ReadTimeout("t3")])
    with pytest.raises(BatchPlanningTimeoutError, match="超时"):
        plan_batch_tasks("b_to", [_ds(1, "etth1", "ETTh1")], fake_ai, retry_wait_seconds=0.0)
    assert len(fake_ai.calls) == 3


def test_tc_t41_st_002_sqlite_saver_persists_checkpoint_and_resumes_by_thread_id(tmp_path: Path) -> None:
    """TC-T41-ST-002 [ST/服务超时] 模拟范围：本地临时 SqliteSaver 在检查点中断后凭 thread_id 无损恢复状态。"""
    cp_db = tmp_path / "checkpoints.sqlite"
    staging = tmp_path / "staging"
    staging.mkdir()
    crash_flag = {"should_crash": True}
    executed_indices: list[int] = []

    def fake_exec_download(state: dict[str, Any]) -> dict[str, Any]:
        idx = state["current_index"]
        if idx == 1 and crash_flag["should_crash"]:
            crash_flag["should_crash"] = False
            raise RuntimeError("simulated power outage at checkpoint 2")
        executed_indices.append(idx)
        return {"last_error": ""}

    def fake_verify(state: dict[str, Any]) -> dict[str, Any]:
        return {"last_error": ""}

    def fake_push(state: dict[str, Any]) -> dict[str, Any]:
        idx = state["current_index"]
        ds_id = state["plan"]["tasks"][idx]["dataset_id"]
        return {"succeeded_ids": [*state.get("succeeded_ids", []), ds_id]}

    datasets = [_ds(1, "d1", "D1"), _ds(2, "d2", "D2")]
    plan_dict = {
        "batch_id": "b_res",
        "tasks": [
            {
                "dataset_id": d.dataset_id, "slug": d.slug, "branch_type": "direct_download",
                "source_url": d.access_url, "download_tool": "httpx",
                "target_mirror_dir": f"/ts_dataset_mirror/datasets/{d.slug}/", "plan_rationale": "ok",
            }
            for d in datasets
        ],
    }

    with open_sqlite_checkpointer(cp_db) as saver:
        graph = build_batch_graph(
            checkpointer=saver,
            plan_fn=lambda s: {"plan": plan_dict, "current_index": 0, "retry_count": 0},
            download_fn=fake_exec_download,
            verify_fn=fake_verify,
            push_fn=fake_push,
        )
        cfg = {"configurable": {"thread_id": "thread_resume_1"}}

        # 第一次运行：第 0 个检查点完成后，在第 1 个检查点模拟断电崩溃
        with pytest.raises(RuntimeError, match="power outage"):
            graph.invoke(
                {"batch_id": "b_res", "thread_id": "thread_resume_1", "staging_dir": str(staging), "datasets": [d.model_dump() for d in datasets]},
                config=cfg,
            )
        assert executed_indices == [0]

        # 凭同一 thread_id 恢复执行：绝不重复执行第 0 个检查点，直接从第 1 个断点完成整批
        final_state = graph.invoke(None, config=cfg)
        assert executed_indices == [0, 1]
        assert final_state["succeeded_ids"] == [1, 2]
        assert final_state["staging_is_empty"] is True


def test_tc_t82_chunked_plan_batch_splits_large_queue_into_safe_chunks() -> None:
    """TC-T82-CHUNK-001 [BVA/防截断] 超过 8 份数据集时自动分片规划（8+8+3），避免单次 LLM 输出超 max_tokens 截断失败。"""
    import json

    class _EchoChunkAI:
        def __init__(self) -> None:
            self.chunk_sizes: list[int] = []

        def create(self, *, response_model: type[T], messages: list[dict[str, str]], **_: Any) -> T:
            payload = json.loads(messages[-1]["content"])
            ds_list = payload["datasets"]
            self.chunk_sizes.append(len(ds_list))
            tasks = [
                {
                    "dataset_id": d["dataset_id"],
                    "slug": d["slug"],
                    "branch_type": "direct_download",
                    "source_url": d["access_url"],
                    "download_tool": "httpx",
                    "target_mirror_dir": f"/ts_dataset_mirror/datasets/{d['slug']}/",
                    "plan_rationale": "ok",
                }
                for d in ds_list
            ]
            return response_model.model_validate({"batch_id": payload["batch_id"], "tasks": tasks})

    datasets = [_ds(i, f"ds_{i}", f"DS-{i}") for i in range(1, 20)]
    ai = _EchoChunkAI()
    plan = plan_batch_tasks("batch_chunk_19", datasets, ai, retry_wait_seconds=0.0)
    assert ai.chunk_sizes == [8, 8, 3]
    assert [t.dataset_id for t in plan.tasks] == list(range(1, 20))
