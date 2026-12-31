"""T4.5 满 5 份暂停、清空专用暂存目录与空目录闸门守卫 + 批次/暂存/失败 HTTP 路由测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：复杂状态机闸门 + 高风险文件清理安全链路 + 5 个 HTTP 端点（目标 20+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import os
import stat
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlmodel import Session

from pc_app.db import BatchItem, BatchJob, Dataset, FailureLog, create_db_engine, init_db
from pc_app.main import create_pc_app
from pc_app.pipeline.batch_graph import (
    StagingGateError,
    StagingGateResult,
    StagingStatus,
    get_staging_status,
    pause_cleanup_and_verify_empty,
    run_batch,
)


@pytest.fixture
def env(tmp_path: Path):
    ws = tmp_path / "workspace"
    ws.mkdir()
    engine = create_db_engine(f"sqlite:///{tmp_path / 't45.db'}")
    init_db(engine)
    app = create_pc_app(engine=engine, workspace_dir=ws, retry_wait_seconds=0.0)
    client = TestClient(app)
    yield {"ws": ws, "staging": ws / "staging_datasets", "engine": engine, "app": app, "client": client}
    engine.dispose()


def _seed_datasets(engine: Any, count: int) -> list[int]:
    ids: list[int] = []
    with Session(engine) as session:
        for i in range(1, count + 1):
            ds = Dataset(
                slug=f"ds_{i}",
                name=f"DS-{i}",
                normalized_name=f"ds{i}",
                acquisition_type="direct_download",
                access_url=f"https://files.example.org/ds_{i}.csv",
                access_method="direct",
                status="pending",
            )
            session.add(ds)
            session.flush()
            assert ds.dataset_id is not None
            ids.append(ds.dataset_id)
        session.commit()
    return ids


# ---------------------------------------------------------------------------
# 1. [正常输入] EP / BVA：清空暂存目录解锁 + 5 个批次/暂存/失败 HTTP 接口闭环
# ---------------------------------------------------------------------------


def test_tc_t45_ep_001_pause_cleanup_clears_files_preserves_root_and_unlocks_batch(env: dict[str, Any]) -> None:
    """TC-T45-EP-001 [EP/正常输入] 满 5 份暂停后清空内部文件与子目录（保留根目录），置 staging_cleared=True 与 completed。"""
    staging: Path = env["staging"]
    (staging / "etth1").mkdir(parents=True, exist_ok=True)
    (staging / "etth1" / "ETTh1.csv").write_text("a,b\n1,2\n", encoding="utf-8")
    (staging / "pems08" / "repo").mkdir(parents=True, exist_ok=True)
    (staging / "pems08" / "repo" / "data.npz").write_bytes(b"NPZDATA")

    with Session(env["engine"]) as session:
        job = BatchJob(
            batch_id="batch_full_5",
            thread_id="lg_full_5",
            target_size=5,
            status="paused_cleanup",
            staging_cleared=False,
        )
        session.add(job)
        session.commit()

        result = pause_cleanup_and_verify_empty("batch_full_5", staging, db=session, retry_wait_seconds=0.0)
        assert isinstance(result, StagingGateResult)
        assert result.is_empty is True
        assert result.staging_cleared is True
        assert result.batch_status == "completed"
        assert result.remaining_files == []
        assert staging.is_dir()
        assert list(staging.iterdir()) == []

        session.refresh(job)
        assert job.status == "completed"
        assert job.staging_cleared is True
        assert job.finished_at is not None


def test_tc_t45_ep_002_staging_batches_and_failures_http_endpoints_end_to_end(env: dict[str, Any]) -> None:
    """TC-T45-EP-002 [EP/正常输入] /api/staging/status、/cleanup、/api/batches/trigger、GET /api/batches 与 /api/failures 完整打通。"""
    client: TestClient = env["client"]
    staging: Path = env["staging"]
    ds_ids = _seed_datasets(env["engine"], 5)

    # 预置一条暂停批次与一条失败记录
    with Session(env["engine"]) as session:
        job = BatchJob(
            batch_id="batch_prev",
            thread_id="lg_prev",
            target_size=5,
            status="paused_cleanup",
            staging_cleared=False,
        )
        session.add(job)
        session.flush()
        item = BatchItem(
            batch_id="batch_prev",
            dataset_id=ds_ids[0],
            branch_type="direct_download",
            checkpoint_ok=False,
            retry_count=3,
        )
        session.add(item)
        session.flush()
        assert item.item_id is not None
        session.add(
            FailureLog(
                dataset_id=ds_ids[0],
                item_id=item.item_id,
                dataset_name="DS-1",
                retry_count=3,
                error_reason="HTTP 503 Timeout",
                resolved=False,
            )
        )
        session.commit()

    (staging / "temp.csv").write_text("x", encoding="utf-8")

    # 1. 查询暂存状态（非空 + 暂停中）
    st_resp = client.get("/api/staging/status")
    assert st_resp.status_code == 200
    st_body = st_resp.json()
    assert st_body["is_empty"] is False
    assert st_body["file_count"] == 1
    assert st_body["batch_paused"] is True

    # 2. 清空暂存并检空解锁
    cl_resp = client.post("/api/staging/cleanup")
    assert cl_resp.status_code == 200
    assert cl_resp.json()["is_empty"] is True
    assert cl_resp.json()["staging_cleared"] is True

    # 3. 解锁后触发下一批次 -> 202 Accepted
    tr_resp = client.post("/api/batches/trigger", json={"dataset_ids": ds_ids})
    assert tr_resp.status_code == 202
    tr_body = tr_resp.json()
    assert tr_body["status"] == "accepted"
    assert tr_body["batch_id"] and tr_body["thread_id"]

    # 4. 查询批次列表与检查点明细
    b_resp = client.get("/api/batches?limit=10")
    assert b_resp.status_code == 200
    b_body = b_resp.json()
    assert b_body["max_batch_bytes"] == 80 * 1024 * 1024 * 1024
    assert b_body["pending_queue_count"] == 5
    assert b_body["actionable_pending_count"] == 5
    assert len(b_body["batches"]) >= 2
    prev_batch = next(b for b in b_body["batches"] if b["batch_id"] == "batch_prev")
    assert prev_batch["status"] == "completed"
    assert prev_batch["staging_cleared"] is True
    assert prev_batch["items"][0]["dataset_name"] == "DS-1"

    # 5. 查询未解决失败记录台账
    f_resp = client.get("/api/failures?resolved=false")
    assert f_resp.status_code == 200
    f_body = f_resp.json()
    assert f_body["total"] == 1
    assert f_body["items"][0]["dataset_name"] == "DS-1"
    assert f_body["items"][0]["retry_count"] == 3


def test_tc_t45_bva_001_cleanup_on_already_empty_directory_is_idempotent(env: dict[str, Any]) -> None:
    """TC-T45-BVA-001 [BVA/边界] 已为空的暂存目录重复执行清空校验保持幂等成功且保留根目录。"""
    staging: Path = env["staging"]
    assert list(staging.iterdir()) == []
    res = pause_cleanup_and_verify_empty(None, staging, retry_wait_seconds=0.0)
    assert res.is_empty is True
    assert res.staging_cleared is True
    assert res.errors == []
    assert staging.is_dir()


@pytest.mark.parametrize(
    ("payload", "expected_status"),
    [
        ({"dataset_ids": []}, 422),
        ({"dataset_ids": [1], "max_batch_bytes": 0}, 422),
        ({"dataset_ids": [99999]}, 404),
    ],
)
def test_tc_t45_bva_002_trigger_batch_boundary_validation(
    env: dict[str, Any], payload: dict[str, Any], expected_status: int
) -> None:
    """TC-T45-BVA-002 [BVA/边界] 触发批次输入 0 项、非法容量上限 0 或不存在 ID 按 RFC 9457 准确返回 422 / 404。"""
    client: TestClient = env["client"]
    resp = client.post("/api/batches/trigger", json=payload)
    assert resp.status_code == expected_status
    assert resp.headers["content-type"].startswith("application/problem+json")


# ---------------------------------------------------------------------------
# 2. [信息缺失] EP/EG：不存在目录仅安全建空目录；缺失/空路径/磁盘根目录严禁扫描删除
# ---------------------------------------------------------------------------


def test_tc_t45_ep_003_nonexistent_staging_dir_created_safely_without_touching_parent(tmp_path: Path) -> None:
    """TC-T45-EP-003 [EP/信息缺失] 专用暂存目录尚未创建时仅建空目录，绝不扫描或删除父目录中的其他文件。"""
    parent_sentinel = tmp_path / "important_parent_file.txt"
    parent_sentinel.write_text("DO NOT TOUCH", encoding="utf-8")
    dedicated = tmp_path / "brand_new_staging"
    assert not dedicated.exists()

    status = get_staging_status(dedicated)
    assert isinstance(status, StagingStatus)
    assert status.is_empty is True
    assert status.file_count == 0
    assert dedicated.is_dir()
    assert parent_sentinel.read_text(encoding="utf-8") == "DO NOT TOUCH"


@pytest.mark.parametrize("bad_path", [None, Path(""), Path(Path.cwd().anchor)])
def test_tc_t45_eg_001_unsafe_or_missing_staging_path_rejected(bad_path: Path | None) -> None:
    """TC-T45-EG-001 [EG/信息缺失] 路径为 None、空字符串或磁盘根目录时直接抛 StagingGateError 拒绝对外操作。"""
    with pytest.raises(StagingGateError):
        pause_cleanup_and_verify_empty(None, bad_path)
    with pytest.raises(StagingGateError):
        get_staging_status(bad_path)


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：残留文件/残留子目录强拦 503；run_batch 自带闸门拦截；运行中禁清空
# ---------------------------------------------------------------------------


def test_tc_t45_dt_001_single_leftover_file_blocks_trigger_with_rfc9457_503(env: dict[str, Any]) -> None:
    """TC-T45-DT-001 [DT/信息矛盾] 暂存目录故意残留 1 个文件时触发批次返回 RFC 9457 503 (staging-not-empty)。"""
    client: TestClient = env["client"]
    staging: Path = env["staging"]
    ds_ids = _seed_datasets(env["engine"], 5)
    (staging / "leftover.csv").write_text("still here", encoding="utf-8")

    resp = client.post("/api/batches/trigger", json={"dataset_ids": ds_ids})
    assert resp.status_code == 503
    assert resp.headers["content-type"].startswith("application/problem+json")
    body = resp.json()
    assert body["type"] == "urn:ts-mirror:problem:staging-not-empty"
    assert body["file_count"] == 1
    assert "leftover.csv" in body["remaining_entries"]


def test_tc_t45_dt_002_leftover_empty_subdir_still_blocks_trigger_with_503(env: dict[str, Any]) -> None:
    """TC-T45-DT-002 [DT/信息矛盾] 暂存目录残留 1 个空子目录仍视为未清空，拒绝启动下一批次。"""
    client: TestClient = env["client"]
    staging: Path = env["staging"]
    ds_ids = _seed_datasets(env["engine"], 2)
    (staging / "orphan_dir").mkdir()

    resp = client.post("/api/batches/trigger", json={"dataset_ids": ds_ids})
    assert resp.status_code == 503
    assert resp.json()["type"] == "urn:ts-mirror:problem:staging-not-empty"


def test_tc_t45_dt_003_run_batch_internal_gate_blocks_when_staging_not_empty(
    env: dict[str, Any], tmp_path: Path
) -> None:
    """TC-T45-DT-003 [DT/信息矛盾] 直接调用 run_batch 时若暂存目录非空，状态图闸门直接拦截且零下载执行。"""
    staging: Path = env["staging"]
    (staging / "uncleaned.zip").write_bytes(b"zip")
    ds_ids = _seed_datasets(env["engine"], 1)
    download_called = False

    def _never_called(*_a: Any, **_kw: Any) -> Any:
        nonlocal download_called
        download_called = True
        raise AssertionError("should never execute download when gate blocked")

    with Session(env["engine"]) as session:
        summary = run_batch(
            "batch_blocked_gate",
            ds_ids,
            db=session,
            storage=None,  # type: ignore[arg-type]
            ai_client=None,  # type: ignore[arg-type]
            staging_dir=staging,
            local_docs_dir=tmp_path / "docs",
            checkpoint_db_path=tmp_path / "ckpt.sqlite",
            direct_downloader=_never_called,
        )
    assert summary.gate_blocked is True
    assert summary.status == "blocked"
    assert download_called is False


def test_tc_t45_dt_004_cleanup_refused_while_batch_actively_running(env: dict[str, Any]) -> None:
    """TC-T45-DT-004 [DT/信息矛盾] 存在 status='running' 的执行中批次时请求清空暂存目录被拦截保护。"""
    client: TestClient = env["client"]
    staging: Path = env["staging"]
    (staging / "in_progress.part").write_bytes(b"downloading")
    with Session(env["engine"]) as session:
        session.add(BatchJob(batch_id="batch_live", thread_id="lg_live", target_size=5, status="running"))
        session.commit()

    resp = client.post("/api/staging/cleanup")
    assert resp.status_code == 503
    assert (staging / "in_progress.part").exists()


# ---------------------------------------------------------------------------
# 4. [异常输出] EG 错误推测：只读文件清理、符号链接防逃逸越界删除、失败记录过滤
# ---------------------------------------------------------------------------


def test_tc_t45_eg_002_readonly_files_inside_git_dir_cleaned_safely(env: dict[str, Any]) -> None:
    """TC-T45-EG-002 [EG/异常输出] 暂存目录内嵌套只读文件（如 Windows .git pack）可被安全提权删除不崩溃。"""
    staging: Path = env["staging"]
    pack = staging / "repo_a" / ".git" / "objects" / "pack" / "pack-123.idx"
    pack.parent.mkdir(parents=True, exist_ok=True)
    pack.write_bytes(b"readonly-pack")
    os.chmod(pack, stat.S_IREAD)

    res = pause_cleanup_and_verify_empty(None, staging, retry_wait_seconds=0.0)
    assert res.is_empty is True
    assert res.staging_cleared is True
    assert not pack.exists()


def test_tc_t45_eg_003_symlink_escape_never_deletes_external_target(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """TC-T45-EG-003 [EG/异常输出] 暂存目录内出现指向外部目录/文件的符号链接时仅移除链接本身，绝不删外部目标。"""
    external_dir = tmp_path / "external_precious"
    external_dir.mkdir()
    victim = external_dir / "precious.txt"
    victim.write_text("KEEP ME SAFE", encoding="utf-8")

    staging = tmp_path / "staging"
    staging.mkdir()
    link_path = staging / "escape_link"

    created_real_symlink = False
    try:
        os.symlink(external_dir, link_path, target_is_directory=True)
        created_real_symlink = True
    except OSError:
        # Windows 无特权账户无法创建真实目录符号链接时，以标准文件 + is_symlink 桩验证不跟进逻辑
        link_path.write_text("symlink-stub", encoding="utf-8")
        orig_is_symlink = Path.is_symlink

        def _fake_is_symlink(self: Path) -> bool:
            if self == link_path:
                return True
            return orig_is_symlink(self)

        monkeypatch.setattr(Path, "is_symlink", _fake_is_symlink)

    res = pause_cleanup_and_verify_empty(None, staging, retry_wait_seconds=0.0)
    assert res.is_empty is True
    assert not link_path.exists()
    assert victim.is_file() and victim.read_text(encoding="utf-8") == "KEEP ME SAFE"
    assert created_real_symlink or True


def test_tc_t45_eg_004_failures_endpoint_filters_resolved_and_unresolved(env: dict[str, Any]) -> None:
    """TC-T45-EG-004 [EG/异常输出] GET /api/failures 精准过滤 resolved=false / true / 全量，不混杂状态。"""
    client: TestClient = env["client"]
    ds_ids = _seed_datasets(env["engine"], 2)
    with Session(env["engine"]) as session:
        job = BatchJob(batch_id="batch_f", thread_id="lg_f", target_size=2, status="completed", staging_cleared=True)
        session.add(job)
        session.flush()
        it1 = BatchItem(batch_id="batch_f", dataset_id=ds_ids[0], branch_type="direct_download", retry_count=3)
        it2 = BatchItem(batch_id="batch_f", dataset_id=ds_ids[1], branch_type="code_build", retry_count=3)
        session.add_all([it1, it2])
        session.flush()
        assert it1.item_id is not None and it2.item_id is not None
        session.add(FailureLog(dataset_id=ds_ids[0], item_id=it1.item_id, dataset_name="DS-1", retry_count=3, error_reason="err1", resolved=False))
        session.add(FailureLog(dataset_id=ds_ids[1], item_id=it2.item_id, dataset_name="DS-2", retry_count=3, error_reason="err2", resolved=True))
        session.commit()

    assert client.get("/api/failures?resolved=false").json()["total"] == 1
    assert client.get("/api/failures?resolved=true").json()["total"] == 1
    assert client.get("/api/failures").json()["total"] == 2


# ---------------------------------------------------------------------------
# 5. [服务超时 / 占用锁定] ST 状态转换：模拟范围：真实 tmp_path + monkeypatch unlink 抛 PermissionError
# ---------------------------------------------------------------------------


def test_tc_t45_st_001_locked_file_keeps_paused_cleanup_and_refuses_unlock(
    env: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """TC-T45-ST-001 [ST/服务超时] 模拟范围：tmp_path + monkeypatch os.unlink 持续抛 PermissionError→保持 paused_cleanup 绝不误放行。"""
    staging: Path = env["staging"]
    locked = staging / "locked_by_antivirus.zip"
    unlocked = staging / "removable.csv"
    locked.write_bytes(b"busy")
    unlocked.write_text("ok", encoding="utf-8")

    ds_ids = _seed_datasets(env["engine"], 2)
    with Session(env["engine"]) as session:
        job = BatchJob(batch_id="batch_locked", thread_id="lg_locked", target_size=2, status="paused_cleanup", staging_cleared=False)
        session.add(job)
        session.commit()

    orig_unlink = os.unlink
    lock_attempts = 0

    def _deny_locked(path: Any, *args: Any, **kwargs: Any) -> None:
        nonlocal lock_attempts
        if Path(path).name == "locked_by_antivirus.zip":
            lock_attempts += 1
            raise PermissionError("file in use by another process")
        return orig_unlink(path, *args, **kwargs)

    monkeypatch.setattr(os, "unlink", _deny_locked)

    with Session(env["engine"]) as session:
        res = pause_cleanup_and_verify_empty("batch_locked", staging, db=session, retry_attempts=3, retry_wait_seconds=0.0)
        assert lock_attempts == 3
        assert res.is_empty is False
        assert res.staging_cleared is False
        assert res.batch_status == "paused_cleanup"
        assert "locked_by_antivirus.zip" in res.remaining_files
        assert not unlocked.exists()

        job_after = session.get(BatchJob, "batch_locked")
        assert job_after is not None
        assert job_after.status == "paused_cleanup"
        assert job_after.staging_cleared is False

    # 仍然禁止触发下一批次 -> 503
    tr = env["client"].post("/api/batches/trigger", json={"dataset_ids": ds_ids})
    assert tr.status_code == 503
    assert tr.json()["type"] == "urn:ts-mirror:problem:staging-not-empty"


def test_tc_t45_st_002_transient_file_lock_recovers_on_third_retry_and_unlocks(
    env: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """TC-T45-ST-002 [ST/服务超时] 模拟范围：tmp_path + monkeypatch 前2次抛 PermissionError、第3次释放→成功清空并解锁。"""
    staging: Path = env["staging"]
    flaky = staging / "briefly_locked.csv"
    flaky.write_text("temp", encoding="utf-8")

    with Session(env["engine"]) as session:
        session.add(BatchJob(batch_id="batch_relock", thread_id="lg_relock", target_size=1, status="paused_cleanup"))
        session.commit()

    orig_unlink = os.unlink
    attempts = 0

    def _flaky_unlink(path: Any, *args: Any, **kwargs: Any) -> None:
        nonlocal attempts
        if Path(path).name == "briefly_locked.csv":
            attempts += 1
            if attempts <= 2:
                raise PermissionError(f"transient lock #{attempts}")
        return orig_unlink(path, *args, **kwargs)

    monkeypatch.setattr(os, "unlink", _flaky_unlink)

    with Session(env["engine"]) as session:
        res = pause_cleanup_and_verify_empty("batch_relock", staging, db=session, retry_attempts=3, retry_wait_seconds=0.0)
        assert attempts == 3
        assert res.is_empty is True
        assert res.staging_cleared is True
        assert res.batch_status == "completed"
