"""T6.5 页面四 & 五：流水线 DAG 监控页（/pipeline）与合并双栏设置/接口页（/settings）测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等/复杂监控与配置双页（Dagre DAG JSON + 折叠日志 + 三文档预览 + SSE 流 + 双栏设置，目标 13+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from fastapi.testclient import TestClient
from sqlmodel import Session

from pc_app.db import BatchItem, BatchJob, Dataset, FailureLog, create_db_engine, init_db
from pc_app.main import create_pc_app
from shared.config import ProxyConfig


@pytest.fixture
def env(tmp_path: Path):
    ws = tmp_path / "ws"
    engine = create_db_engine(f"sqlite:///{tmp_path / 't65.db'}")
    init_db(engine)
    proxy = ProxyConfig(scheme="http", host="127.0.0.1", port=7890, enabled=True)
    app = create_pc_app(engine=engine, workspace_dir=ws, proxy_cfg=proxy, retry_wait_seconds=0.0)
    client = TestClient(app)
    yield {"ws": ws, "staging": ws / "staging_datasets", "engine": engine, "app": app, "client": client}
    engine.dispose()


def _seed_batch_with_ok_and_failed(engine: Any) -> tuple[int, int]:
    with Session(engine) as session:
        ds_ok = Dataset(
            slug="etth1", name="ETTh1", normalized_name="etth1", acquisition_type="direct_download",
            access_url="https://a.org/etth1.csv", access_method="direct", status="downloaded",
            mirror_path="/ts_dataset_mirror/datasets/etth1/ETTh1.csv", file_size=2048,
        )
        ds_fail = Dataset(
            slug="broken", name="BrokenTS", normalized_name="brokents", acquisition_type="code_build",
            access_url="https://github.com/org/broken.git", access_method="git", status="failed",
        )
        session.add_all([ds_ok, ds_fail])
        session.flush()
        assert ds_ok.dataset_id is not None and ds_fail.dataset_id is not None

        job = BatchJob(batch_id="batch_12", thread_id="lg_12", target_size=2, status="completed", staging_cleared=True)
        session.add(job)
        session.flush()

        it_ok = BatchItem(batch_id="batch_12", dataset_id=ds_ok.dataset_id, branch_type="direct_download", checkpoint_ok=True, retry_count=0)
        it_fail = BatchItem(batch_id="batch_12", dataset_id=ds_fail.dataset_id, branch_type="code_build", checkpoint_ok=False, retry_count=3)
        session.add_all([it_ok, it_fail])
        session.flush()
        assert it_ok.item_id is not None and it_fail.item_id is not None

        session.add(
            FailureLog(
                dataset_id=ds_fail.dataset_id,
                item_id=it_fail.item_id,
                dataset_name="BrokenTS",
                retry_count=3,
                error_reason="Build exited with code 2: missing shard",
                resolved=False,
            )
        )
        session.commit()
        return it_ok.item_id, it_fail.item_id


# ---------------------------------------------------------------------------
# 1. [正常输入] EP：DAG JSON 导出、失败步默认展开、三文档预览、双栏设置与热保存
# ---------------------------------------------------------------------------


def test_tc_t65_ep_001_pipeline_outputs_dag_json_and_failed_step_defaults_open(env: dict[str, Any]) -> None:
    """TC-T65-EP-001 [EP/正常输入] /pipeline 输出 Dagre.js 所需 graph_json；失败检查点折叠日志默认含 open，成功步收起。"""
    ok_item_id, fail_item_id = _seed_batch_with_ok_and_failed(env["engine"])
    resp = env["client"].get("/pipeline")
    assert resp.status_code == 200
    html = resp.text

    assert "/static/vendor/dagre.min.js" in html
    assert "/static/vendor/ansi_up.min.js" in html
    m = re.search(r'<script id="dag-graph-json" type="application/json">(.*?)</script>', html, re.S)
    assert m is not None
    dag = json.loads(m.group(1))
    node_ids = {n["id"] for n in dag["nodes"]}
    assert {"check_gate", "plan_batch", "exec_download", "exec_code_build", "verify_checkpoint", "verify_staging_empty"}.issubset(node_ids)

    # 失败项折叠日志默认带 open 属性展开；成功项不强制展开失败步
    fail_log_html = env["client"].get(f"/partials/pipeline/job-log/{fail_item_id}").text
    assert "<details open" in fail_log_html
    assert "missing shard" in fail_log_html

    ok_log_html = env["client"].get(f"/partials/pipeline/job-log/{ok_item_id}").text
    assert "<details open" not in ok_log_html
    assert "ETTh1" in ok_log_html


@pytest.mark.parametrize("doc_type", ["manifest", "downloads", "failures"])
def test_tc_t65_ep_002_doc_preview_partials_render_all_three_ssot_docs(env: dict[str, Any], doc_type: str) -> None:
    """TC-T65-EP-002 [EP/正常输入] /partials/doc-preview/{manifest|downloads|failures} 均返回 200 与权威 Markdown 渲染。"""
    _seed_batch_with_ok_and_failed(env["engine"])
    resp = env["client"].get(f"/partials/doc-preview/{doc_type}")
    assert resp.status_code == 200
    assert ".md" in resp.text


def test_tc_t65_ep_003_settings_dual_column_renders_and_proxy_form_saves(env: dict[str, Any]) -> None:
    """TC-T65-EP-003 [EP/正常输入] /settings 同页渲染左栏本机设置与右栏实验室接口/代码模板，表单修改端口立即生效。"""
    resp = env["client"].get("/settings")
    assert resp.status_code == 200
    html = resp.text
    assert "settings-grid" in html
    assert "127.0.0.1:8100" in html
    assert "httpx" in html
    assert "curl" in html.lower()
    assert "/docs" in html

    save = env["client"].post(
        "/partials/settings/proxy",
        data={"scheme": "socks5", "host": "127.0.0.1", "port": "7897", "enabled": "true"},
    )
    assert save.status_code == 200
    assert "7897" in save.text
    assert env["app"].state.proxy_cfg.port == 7897
    assert env["app"].state.proxy_cfg.scheme == "socks5"


# ---------------------------------------------------------------------------
# 2. [信息缺失] EP：尚无运行批次时展示清晰空闲空态，绝不编造假批次
# ---------------------------------------------------------------------------


def test_tc_t65_ep_004_empty_pipeline_shows_clean_idle_state(env: dict[str, Any]) -> None:
    """TC-T65-EP-004 [EP/信息缺失] 数据库尚无任何批次任务时展示清晰空闲提示，不编造假检查点日志。"""
    resp = env["client"].get("/pipeline")
    assert resp.status_code == 200
    assert "暂无" in resp.text


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：暂存目录非空时清晰渲染闸门阻断告警；不存在 item_id 返回 404
# ---------------------------------------------------------------------------


def test_tc_t65_dt_001_nonempty_staging_shows_gate_lock_warning_on_pipeline(env: dict[str, Any]) -> None:
    """TC-T65-DT-001 [DT/信息矛盾] 暂存目录残留文件时，/pipeline 醒目提示暂存目录非空并引导先执行清空检空。"""
    (env["staging"] / "leftover.zip").write_bytes(b"zip")
    resp = env["client"].get("/pipeline")
    assert resp.status_code == 200
    assert "非空" in resp.text
    assert "leftover.zip" in resp.text or "清空" in resp.text


def test_tc_t65_dt_002_nonexistent_job_log_returns_404(env: dict[str, Any]) -> None:
    """TC-T65-DT-002 [DT/信息矛盾] 查询不存在的检查点 item_id=99999 日志返回 404。"""
    resp = env["client"].get("/partials/pipeline/job-log/99999")
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# 4. [异常输出] EG 错误推测：未知文档类型 404、恶意日志 XSS/ANSI 消毒、非法代理端口拦截保留原值
# ---------------------------------------------------------------------------


def test_tc_t65_eg_001_unknown_doc_preview_type_returns_404(env: dict[str, Any]) -> None:
    """TC-T65-EG-001 [EG/异常输出] 请求非法文档类型 /partials/doc-preview/invalid 被拦截返回 404。"""
    resp = env["client"].get("/partials/doc-preview/invalid")
    assert resp.status_code == 404


def test_tc_t65_eg_002_malicious_script_and_broken_ansi_in_job_log_escaped(env: dict[str, Any]) -> None:
    """TC-T65-EG-002 [EG/异常输出] 失败日志含 <script> 与畸形 ANSI 控制序列时被安全转义，绝不执行注入脚本。"""
    _, fail_item_id = _seed_batch_with_ok_and_failed(env["engine"])
    with Session(env["engine"]) as session:
        log = session.get(FailureLog, 1)
        assert log is not None
        log.error_reason = "\x1b[31mERR\x1b[0m <script>alert('log-xss')</script>"
        session.commit()

    resp = env["client"].get(f"/partials/pipeline/job-log/{fail_item_id}")
    assert resp.status_code == 200
    assert "<script>alert('log-xss')</script>" not in resp.text
    assert "&lt;script&gt;" in resp.text


@pytest.mark.parametrize("bad_port", ["0", "99999", "not_num"])
def test_tc_t65_eg_003_invalid_proxy_port_on_settings_form_rejected_and_preserves_old(
    env: dict[str, Any], bad_port: str
) -> None:
    """TC-T65-EG-003 [EG/异常输出] 网页表单提交非法端口号 0/99999/非数字时返回红字错误并完整保留原端口 7890。"""
    resp = env["client"].post(
        "/partials/settings/proxy",
        data={"scheme": "http", "host": "127.0.0.1", "port": bad_port, "enabled": "true"},
    )
    assert resp.status_code == 200
    assert "text-err" in resp.text
    assert env["app"].state.proxy_cfg.port == 7890


# ---------------------------------------------------------------------------
# 5. [服务超时] ST 状态转换：模拟范围：TestClient 模拟 SSE 超时断连与 respx 代理探活超时
# ---------------------------------------------------------------------------


def test_tc_t65_st_001_sse_log_stream_emits_reconnect_retry_and_handles_timeout(env: dict[str, Any]) -> None:
    """TC-T65-ST-001 [ST/服务超时] 模拟范围：TestClient 注入超时 SSE 事件源→输出 retry 重连指令与告警事件不崩溃。"""
    def _timeout_gen():
        yield "event: log\ndata: step-1 started\n\n"
        raise TimeoutError("sse stream read timeout")

    env["app"].state.sse_stream_factory = _timeout_gen
    resp = env["client"].get("/api/pipeline/stream")
    assert resp.status_code == 200
    assert "text/event-stream" in resp.headers["content-type"]
    assert "retry: 3000" in resp.text
    assert "超时" in resp.text


@respx.mock
def test_tc_t65_st_002_settings_proxy_test_button_timeout_renders_red_alert(env: dict[str, Any]) -> None:
    """TC-T65-ST-002 [ST/服务超时] 模拟范围：respx 模拟代理探活 ConnectTimeout→设置页回显红字超时告警不卡死。"""
    respx.get("https://api.openalex.org/works").mock(side_effect=httpx.ConnectTimeout("proxy timeout"))
    resp = env["client"].post("/partials/settings/proxy-test")
    assert resp.status_code == 200
    assert "text-err" in resp.text
    assert "超时" in resp.text


def test_tc_t65_ep_005_pipeline_live_logs_partial_renders_and_escapes_xss(env: dict[str, Any]) -> None:
    """TC-T65-EP-005 [EP/安全] /partials/pipeline/live-logs 实时展示采集日志并对潜在 XSS 载荷 100% 转义。"""
    empty_resp = env["client"].get("/partials/pipeline/live-logs")
    assert empty_resp.status_code == 200
    assert "暂无实时执行日志" in empty_resp.text

    env["app"].state.pipeline_logs.append("[12:00:01] [INFO] 拉取学术源 openalex_iclr 完成")
    env["app"].state.pipeline_logs.append("[12:00:02] [WARN] <script>alert('live-xss')</script>")

    filled_resp = env["client"].get("/partials/pipeline/live-logs")
    assert filled_resp.status_code == 200
    assert "openalex_iclr" in filled_resp.text
    assert "<script>alert('live-xss')</script>" not in filled_resp.text
    assert "&lt;script&gt;" in filled_resp.text


def test_tc_t65_ep_006_pipeline_state_and_clear_stale_endpoint(env: dict[str, Any]) -> None:
    """TC-T65-EP-006 [EP/状态监控] GET /api/pipeline/state 返回实时步骤高亮态；POST /api/pipeline/clear-stale 清理未运行批次与日志。"""
    with Session(env["engine"]) as session:
        session.add(BatchJob(batch_id="stale_1", thread_id="lg_stale_1", target_size=5, status="planning", staging_cleared=False))
        session.commit()
    env["app"].state.pipeline_logs.append("[12:00:00] [INFO] stale log")
    env["app"].state.pipeline_state["completed_stages"].append("fetch_papers")

    st = env["client"].get("/api/pipeline/state")
    assert st.status_code == 200
    assert "fetch_papers" in st.json()["completed_stages"]

    cleared = env["client"].post("/api/pipeline/clear-stale", json={"clear_fetched_papers": False})
    assert cleared.status_code == 200
    assert cleared.json()["removed_batches"] == 1
    assert list(env["app"].state.pipeline_logs) == []
    assert env["app"].state.pipeline_state["completed_stages"] == []


def test_tc_t65_dt_003_trigger_batch_skips_missing_url_datasets_and_picks_actionable_only(env: dict[str, Any]) -> None:
    """TC-T65-DT-003 [DT/边界] 触发新批次自动选队时只选含 access_url 的数据集；若全部缺链返回 422 清晰提示。"""
    with Session(env["engine"]) as session:
        session.add(
            Dataset(
                slug="no_url_ds", name="NoUrlDS", normalized_name="nourlds",
                acquisition_type="manual_or_unknown", access_url="", access_method="论文未提供链接", status="pending",
            )
        )
        session.commit()

    # 仅存在缺链数据集 → 立即返回 422 提示，不创建僵尸 planning 批次
    r_none = env["client"].post("/api/batches/trigger", json={"dataset_ids": None})
    assert r_none.status_code == 422
    assert "缺失原始下载链接" in r_none.json()["detail"]

    # 新增含下载链接的数据集后 → 自动跳过 NoUrlDS，精准选中含链接项
    with Session(env["engine"]) as session:
        ds_ok = Dataset(
            slug="has_url_ds", name="HasUrlDS", normalized_name="hasurlds",
            acquisition_type="direct_download", access_url="https://files.example.org/data.csv",
            access_method="官方直链", status="pending",
        )
        session.add(ds_ok)
        session.commit()
        session.refresh(ds_ok)
        ok_id = ds_ok.dataset_id

    r_ok = env["client"].post("/api/batches/trigger", json={"dataset_ids": None})
    assert r_ok.status_code == 202
    assert r_ok.json()["dataset_ids"] == [ok_id]


# ---------------------------------------------------------------------------
# 6. [T8.3 80 GB 容量进度条、probe_capacity 节点与 ts_builder 路径展示]
# ---------------------------------------------------------------------------


def test_tc_t83_ep_001_pipeline_renders_80gb_capacity_meter_and_probe_capacity_node(env: dict[str, Any]) -> None:
    """TC-T83-EP-001 [EP/T8.3] /api/pipeline/state 与 /pipeline 返回并渲染 80 GB 动态容量进度条及 probe_capacity 节点。"""
    (env["staging"] / "sample.csv").write_bytes(b"x" * 1024)
    st_resp = env["client"].get("/api/pipeline/state")
    assert st_resp.status_code == 200
    st = st_resp.json()
    assert st["staging_used_bytes"] == 1024
    assert st["max_batch_bytes"] == 80 * 1024 * 1024 * 1024

    page_resp = env["client"].get("/pipeline")
    assert page_resp.status_code == 200
    html = page_resp.text
    assert "80.00 GB" in html
    assert "暂存容量" in html
    assert "满 5 份" not in html
    m = re.search(r'<script id="dag-graph-json" type="application/json">(.*?)</script>', html, re.S)
    assert m is not None
    dag = json.loads(m.group(1))
    assert "probe_capacity" in {n["id"] for n in dag["nodes"]}

    home_html = env["client"].get("/").text
    assert "80 GB" in home_html


def test_tc_t83_ep_002_settings_renders_80gb_limit_and_builder_python_path(env: dict[str, Any]) -> None:
    """TC-T83-EP-002 [EP/T8.3] /api/settings 与 /settings 展示 80 GB 单批容量阈值与代码构建 Python 环境路径。"""
    api_resp = env["client"].get("/api/settings")
    assert api_resp.status_code == 200
    cfg = api_resp.json()
    assert cfg["max_batch_bytes"] == 80 * 1024 * 1024 * 1024
    assert cfg["builder_python"]

    html = env["client"].get("/settings").text
    assert "80 GB" in html
    assert "代码构建解释器" in html
    assert cfg["builder_python"] in html


def test_incident_running_worker_cannot_be_cleared(env: dict[str, Any]) -> None:
    with Session(env["engine"]) as session:
        session.add(BatchJob(batch_id="active", thread_id="lg_active", target_size=2, status="running"))
        session.commit()
    env["app"].state.pipeline_state["running"] = True
    (env["staging"] / "inflight.part").write_bytes(b"data")
    assert env["client"].post("/api/pipeline/clear-stale", json={"clear_batch_history": True}).status_code == 409
    assert env["client"].post("/api/staging/cleanup").status_code == 503
    assert "强制清空暂存目录并检空" not in env["client"].get("/pipeline").text
    assert (env["staging"] / "inflight.part").is_file()


def test_tc_t83_ep_003_sidebar_batch_items_scrollable_and_clear_batch_history_works(env: dict[str, Any]) -> None:
    """TC-T83-EP-003 [EP/UI] 左侧批次项固定高度可滚动不撑变形、未运行项显示待执行；清空批次后左侧列表立即消失且保持文档一致。"""
    with Session(env["engine"]) as session:
        job = BatchJob(batch_id="batch_big_15", thread_id="lg_big_15", target_size=15, status="completed", staging_cleared=True)
        session.add(job)
        session.flush()
        for i in range(1, 16):
            ds = Dataset(
                slug=f"item_{i}", name=f"Long Dataset Name {i}", normalized_name=f"item{i}",
                acquisition_type="direct_download", access_url=f"https://example.org/{i}.csv",
                access_method="direct", status="failed" if i <= 2 else "pending",
            )
            session.add(ds)
            session.flush()
            assert ds.dataset_id is not None
            it = BatchItem(
                batch_id="batch_big_15", dataset_id=ds.dataset_id, branch_type="direct_download",
                checkpoint_ok=False, retry_count=3 if i <= 2 else 0,
            )
            session.add(it)
            session.flush()
            if i <= 2:
                assert it.item_id is not None
                session.add(
                    FailureLog(
                        dataset_id=ds.dataset_id, item_id=it.item_id, dataset_name=ds.name,
                        retry_count=3, error_reason="err", resolved=False,
                    )
                )
        session.commit()

    page_html = env["client"].get("/pipeline").text
    assert "batch-items-scroll" in page_html
    assert "待执行" in page_html

    res = env["client"].post("/api/pipeline/clear-stale", json={"clear_batch_history": True})
    assert res.status_code == 200
    assert res.json()["removed_batches"] >= 1

    after_html = env["client"].get("/pipeline").text
    assert "暂无运行批次" in after_html
    assert "batch_big_15" not in after_html


def test_tc_t83_st_001_startup_recovers_orphaned_running_batch_after_power_outage(tmp_path: Path) -> None:
    """TC-T83-ST-001 [ST/断电恢复] 服务启动时自动将断电遗留的 running 批次恢复为 paused_cleanup，避免清空暂存 503 死锁。"""
    ws = tmp_path / "ws_reboot"
    engine = create_db_engine(f"sqlite:///{tmp_path / 'reboot.db'}")
    init_db(engine)
    with Session(engine) as session:
        session.add(BatchJob(batch_id="batch_powercut", thread_id="lg_powercut", target_size=5, status="running"))
        session.commit()

    app = create_pc_app(engine=engine, workspace_dir=ws, retry_wait_seconds=0.0, enable_scheduler=False)
    client = TestClient(app)
    (ws / "staging_datasets" / "leftover.tmp").write_bytes(b"abc")

    cl = client.post("/api/staging/cleanup")
    assert cl.status_code == 200
    assert cl.json()["is_empty"] is True
    engine.dispose()
