"""T5.2 APScheduler 定时任务挂载、防重入锁与动态周期热重载测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：普通/中等定时调度基础设施（目标 15 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import logging
import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlmodel import Session

from pc_app.db import SystemSetting, create_db_engine, init_db
from pc_app.main import create_pc_app
from pc_app.scheduler import (
    DEFAULT_ENRICH_CRON,
    DEFAULT_FETCH_CRON,
    JOB_ENRICH_METADATA,
    JOB_PAPER_FETCH,
    SETTING_KEY_ENRICH_CRON,
    SETTING_KEY_FETCH_CRON,
    InvalidCronError,
    MirrorScheduler,
    validate_cron_expression,
)


@pytest.fixture
def engine(tmp_path: Path):
    eng = create_db_engine(f"sqlite:///{tmp_path / 't52.db'}")
    init_db(eng)
    yield eng
    eng.dispose()


# ---------------------------------------------------------------------------
# 1. [正常输入] EP：按 SYSTEM_SETTINGS 注册双作业、实时热重载并落库、FastAPI lifespan 集成
# ---------------------------------------------------------------------------


def test_tc_t52_ep_001_registers_both_jobs_from_system_settings(engine) -> None:
    """TC-T52-EP-001 [EP/正常输入] 论文拉取与 AI 补全作业按 SYSTEM_SETTINGS 自定义 Cron 正确注册且 max_instances=1。"""
    with Session(engine) as session:
        session.add(SystemSetting(config_key=SETTING_KEY_FETCH_CRON, config_value="15 4 * * *"))
        session.add(SystemSetting(config_key=SETTING_KEY_ENRICH_CRON, config_value="45 5 * * *"))
        session.commit()

    sched = MirrorScheduler(engine=engine, paper_fetch_fn=lambda: None, enrich_fn=lambda: None)
    try:
        sched.start()
        statuses = {j["job_id"]: j for j in sched.get_jobs_status()}
        assert set(statuses.keys()) == {JOB_PAPER_FETCH, JOB_ENRICH_METADATA}
        assert statuses[JOB_PAPER_FETCH]["cron"] == "15 4 * * *"
        assert statuses[JOB_ENRICH_METADATA]["cron"] == "45 5 * * *"
        assert statuses[JOB_PAPER_FETCH]["max_instances"] == 1
        assert statuses[JOB_ENRICH_METADATA]["max_instances"] == 1
        assert statuses[JOB_PAPER_FETCH]["next_run_time"] is not None
    finally:
        sched.shutdown()


def test_tc_t52_ep_002_hot_reload_cron_updates_trigger_and_persists_setting(engine) -> None:
    """TC-T52-EP-002 [EP/正常输入] 修改周期后实时热重载 APScheduler 触发器并同步持久化至 SYSTEM_SETTINGS。"""
    sched = MirrorScheduler(engine=engine, paper_fetch_fn=lambda: None, enrich_fn=lambda: None)
    try:
        sched.start()
        updated = sched.reload_job_schedule(JOB_ENRICH_METADATA, "0 6 * * 1")
        assert updated == "0 6 * * 1"

        statuses = {j["job_id"]: j for j in sched.get_jobs_status()}
        assert statuses[JOB_ENRICH_METADATA]["cron"] == "0 6 * * 1"

        with Session(engine) as session:
            row = session.get(SystemSetting, SETTING_KEY_ENRICH_CRON)
            assert row is not None and row.config_value == "0 6 * * 1"
    finally:
        sched.shutdown()


def test_tc_t52_ep_003_fastapi_lifespan_starts_and_stops_scheduler(tmp_path: Path) -> None:
    """TC-T52-EP-003 [EP/正常输入] FastAPI lifespan 钩子自动启动并在退出时优雅关闭 MirrorScheduler。"""
    eng = create_db_engine(f"sqlite:///{tmp_path / 'lifespan.db'}")
    init_db(eng)
    app = create_pc_app(engine=eng, workspace_dir=tmp_path / "ws")

    with TestClient(app):
        sched = app.state.scheduler
        assert sched is not None
        assert sched.running is True
        ids = {j["job_id"] for j in sched.get_jobs_status()}
        assert ids == {JOB_PAPER_FETCH, JOB_ENRICH_METADATA}

    assert app.state.scheduler.running is False
    eng.dispose()


# ---------------------------------------------------------------------------
# 2. [信息缺失 & 边界值 BVA] 缺失自定义 Cron 走默认周期不崩溃；边界合法 5 段 Cron 放行
# ---------------------------------------------------------------------------


def test_tc_t52_ep_004_missing_or_blank_cron_settings_fallback_to_defaults(engine) -> None:
    """TC-T52-EP-004 [EP/信息缺失] SYSTEM_SETTINGS 缺失或为空白 Cron 时安全采用默认周期注册，绝不崩溃。"""
    with Session(engine) as session:
        session.add(SystemSetting(config_key=SETTING_KEY_FETCH_CRON, config_value="   "))
        session.commit()

    sched = MirrorScheduler(engine=engine, paper_fetch_fn=lambda: None, enrich_fn=lambda: None)
    try:
        sched.start()
        statuses = {j["job_id"]: j for j in sched.get_jobs_status()}
        assert statuses[JOB_PAPER_FETCH]["cron"] == DEFAULT_FETCH_CRON
        assert statuses[JOB_ENRICH_METADATA]["cron"] == DEFAULT_ENRICH_CRON
    finally:
        sched.shutdown()


@pytest.mark.parametrize("valid_cron", ["0 0 1 1 *", "59 23 31 12 6", "*/15 * * * *"])
def test_tc_t52_bva_001_valid_boundary_cron_expressions_accepted(valid_cron: str) -> None:
    """TC-T52-BVA-001 [BVA/边界值] 边界合法 5 段 Cron 表达式均通过校验并构造 CronTrigger。"""
    trigger = validate_cron_expression(valid_cron)
    assert trigger is not None


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：作业执行中重复触发并发冲突安全跳过并记告警；未知 job_id 拒绝
# ---------------------------------------------------------------------------


def test_tc_t52_dt_001_concurrent_reentrant_trigger_skipped_with_warning(
    engine, caplog: pytest.LogCaptureFixture
) -> None:
    """TC-T52-DT-001 [DT/信息矛盾] 同一作业正在执行中再次触发时识别并发冲突并安全跳过且记录 WARNING 日志。"""
    started = threading.Event()
    release = threading.Event()
    run_count = 0

    def _blocking_job() -> None:
        nonlocal run_count
        run_count += 1
        started.set()
        release.wait(timeout=3.0)

    sched = MirrorScheduler(engine=engine, paper_fetch_fn=_blocking_job, enrich_fn=lambda: None)
    try:
        sched.start()
        t1 = threading.Thread(target=sched.trigger_now, args=(JOB_PAPER_FETCH,))
        t1.start()
        assert started.wait(timeout=2.0)

        with caplog.at_level(logging.WARNING):
            second_outcome = sched.trigger_now(JOB_PAPER_FETCH)

        release.set()
        t1.join(timeout=2.0)

        assert second_outcome == "skipped_concurrent"
        assert run_count == 1
        statuses = {j["job_id"]: j for j in sched.get_jobs_status()}
        assert statuses[JOB_PAPER_FETCH]["skipped_concurrent_count"] == 1
        assert any("并发" in rec.message for rec in caplog.records)
    finally:
        release.set()
        sched.shutdown()


def test_tc_t52_dt_002_reload_unknown_job_id_rejected(engine) -> None:
    """TC-T52-DT-002 [DT/信息矛盾] 热重载不存在的 job_id 抛出 ValueError 且不破坏已有作业。"""
    sched = MirrorScheduler(engine=engine, paper_fetch_fn=lambda: None, enrich_fn=lambda: None)
    try:
        sched.start()
        with pytest.raises(ValueError, match="未知"):
            sched.reload_job_schedule("nonexistent_job", "0 3 * * *")
        assert len(sched.get_jobs_status()) == 2
    finally:
        sched.shutdown()


# ---------------------------------------------------------------------------
# 4. [异常输出] EG 错误推测：5 类非法 Cron 拦截报错并完整保留原有效触发器与数据库设置
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_cron",
    [
        "99 99 * * *",
        "* * *",
        "not a cron",
        "",
        "0 25 * * *",
    ],
)
def test_tc_t52_eg_001_invalid_cron_rejected_and_preserves_existing_schedule(engine, bad_cron: str) -> None:
    """TC-T52-EG-001 [EG/异常输出] 提交 5 类非法 Cron 表达式均抛 InvalidCronError 且原触发器与 DB 配置毫发无损。"""
    sched = MirrorScheduler(engine=engine, paper_fetch_fn=lambda: None, enrich_fn=lambda: None)
    try:
        sched.start()
        sched.reload_job_schedule(JOB_PAPER_FETCH, "10 2 * * *")
        before_next = {j["job_id"]: j["next_run_time"] for j in sched.get_jobs_status()}[JOB_PAPER_FETCH]

        with pytest.raises(InvalidCronError):
            sched.reload_job_schedule(JOB_PAPER_FETCH, bad_cron)

        after = {j["job_id"]: j for j in sched.get_jobs_status()}[JOB_PAPER_FETCH]
        assert after["cron"] == "10 2 * * *"
        assert after["next_run_time"] == before_next
        with Session(engine) as session:
            row = session.get(SystemSetting, SETTING_KEY_FETCH_CRON)
            assert row is not None and row.config_value == "10 2 * * *"
    finally:
        sched.shutdown()


# ---------------------------------------------------------------------------
# 5. [服务超时 / 异常隔离] ST 状态转换：模拟范围：本地内存 BackgroundScheduler + 短超时阻塞/抛错桩
# ---------------------------------------------------------------------------


def test_tc_t52_st_001_job_exception_isolated_and_next_run_succeeds(engine) -> None:
    """TC-T52-ST-001 [ST/服务超时] 模拟范围：本地内存调度器首轮抛 RuntimeError 隔离，不挂死且次轮正常执行。"""
    calls = 0

    def _flaky_job() -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("transient pipeline crash")

    sched = MirrorScheduler(engine=engine, paper_fetch_fn=_flaky_job, enrich_fn=lambda: None)
    try:
        sched.start()
        assert sched.trigger_now(JOB_PAPER_FETCH) == "error"
        assert sched.running is True
        assert sched.trigger_now(JOB_PAPER_FETCH) == "ok"
        assert calls == 2
        statuses = {j["job_id"]: j for j in sched.get_jobs_status()}
        assert statuses[JOB_PAPER_FETCH]["error_count"] == 1
    finally:
        sched.shutdown()


def test_tc_t52_st_002_blocking_job_timeout_isolated_and_scheduler_stays_alive(engine) -> None:
    """TC-T52-ST-002 [ST/服务超时] 模拟范围：本地内存 BackgroundScheduler + 短超时阻塞桩(timeout=0.15s)，不等待长时钟。"""
    should_block = {"flag": True}
    completed = 0

    def _slow_then_fast() -> None:
        nonlocal completed
        if should_block["flag"]:
            time.sleep(2.0)
            return
        completed += 1

    sched = MirrorScheduler(
        engine=engine,
        paper_fetch_fn=_slow_then_fast,
        enrich_fn=lambda: None,
        job_timeout_seconds=0.15,
    )
    try:
        sched.start()
        t0 = time.monotonic()
        res1 = sched.trigger_now(JOB_PAPER_FETCH)
        elapsed = time.monotonic() - t0
        assert res1 == "timeout"
        assert elapsed < 1.0  # 超时快速隔离回退，不挂死主线程

        should_block["flag"] = False
        res2 = sched.trigger_now(JOB_PAPER_FETCH)
        assert res2 == "ok"
        assert completed == 1
        assert sched.running is True
    finally:
        sched.shutdown()


def test_tc_t52_st_003_misfire_grace_time_and_coalesce_configured(engine) -> None:
    """TC-T52-ST-003 [ST/服务超时] 双作业均配置合理 misfire_grace_time 与 coalesce=True 防止错过触发风暴。"""
    sched = MirrorScheduler(
        engine=engine,
        paper_fetch_fn=lambda: None,
        enrich_fn=lambda: None,
        misfire_grace_time=300,
    )
    try:
        sched.start()
        for info in sched.get_jobs_status():
            assert info["misfire_grace_time"] == 300
            assert info["coalesce"] is True
    finally:
        sched.shutdown()
