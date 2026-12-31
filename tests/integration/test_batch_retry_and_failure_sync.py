"""T4.4 失败精确重试 3 次回边与终态失败单事务强同步测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：复杂流程/状态机 + 核心高风险三方一致性链路（目标 18 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Any, TypeVar

import pytest
from pydantic import BaseModel
from sqlmodel import Session, select

from pc_app.db import BatchItem, BatchJob, Dataset, FailureLog, create_db_engine, init_db
from pc_app.pipeline.acquirers import AcquireArtifact, AcquireError, AcquireTimeoutError, VerificationResult
from pc_app.pipeline.batch_graph import (
    BatchRunSummary,
    FailureLogDTO,
    record_terminal_failure,
    run_batch,
    sanitize_error_reason,
)
from shared.openlist_client import RemoteFileMeta, StorageAdapter, StorageError
from shared.schemas import BatchExecutionPlan, BatchTaskPlanItem

T = TypeVar("T", bound=BaseModel)


@pytest.fixture
def db_session(tmp_path: Path):
    engine = create_db_engine(f"sqlite:///{tmp_path / 't44.db'}")
    init_db(engine)
    with Session(engine) as session:
        yield session
    engine.dispose()


class _FakeStorage(StorageAdapter):
    def __init__(self, *, fail_upload_once_for: str | None = None) -> None:
        self.files: dict[str, bytes] = {}
        self.upload_history: list[str] = []
        self._fail_once = fail_upload_once_for
        self._failed_already = False

    def authenticate(self) -> str:
        return "fake-token"

    def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> RemoteFileMeta:
        if self._fail_once and self._fail_once in remote_path and not self._failed_already:
            self._failed_already = True
            raise StorageError(f"模拟上传瞬时故障: {remote_path}")
        data = local_path.read_bytes()
        self.files[remote_path] = data
        self.upload_history.append(remote_path)
        return RemoteFileMeta(name=local_path.name, path=remote_path, size=len(data), is_dir=False)

    def get_meta(self, remote_path: str) -> RemoteFileMeta:
        if remote_path not in self.files:
            raise StorageError(f"远端文件不存在: {remote_path}")
        return RemoteFileMeta(
            name=Path(remote_path).name,
            path=remote_path,
            size=len(self.files[remote_path]),
            is_dir=False,
        )

    def list_dir(self, remote_dir: str) -> list[RemoteFileMeta]:
        prefix = remote_dir.rstrip("/") + "/"
        return [
            RemoteFileMeta(name=Path(p).name, path=p, size=len(b), is_dir=False)
            for p, b in self.files.items()
            if p.startswith(prefix)
        ]

    def download_to(self, remote_path: str, local_dest: Path) -> Path:
        local_dest.parent.mkdir(parents=True, exist_ok=True)
        local_dest.write_bytes(self.files[remote_path])
        return local_dest

    def remove_path(self, remote_dir: str, names: list[str]) -> None:
        prefix = remote_dir.rstrip("/") + "/"
        for name in names:
            self.files.pop(prefix + name, None)


class _PlanAI:
    def __init__(self, plan_builder: Any) -> None:
        self._builder = plan_builder

    def create(
        self,
        *,
        response_model: type[T],
        messages: list[dict[str, str]],
        max_retries: int = 3,
        temperature: float = 0.0,
    ) -> T:
        payload = json.loads(messages[1]["content"])
        plan = self._builder(payload["batch_id"], payload["datasets"])
        return response_model.model_validate(plan)


def _seed_pending_datasets(session: Session, specs: list[tuple[str, str, str]]) -> list[Dataset]:
    created: list[Dataset] = []
    for name, acq_type, url in specs:
        slug = name.lower().replace("-", "_")
        ds = Dataset(
            slug=slug,
            name=name,
            normalized_name=slug.replace("_", ""),
            acquisition_type=acq_type,
            access_url=url,
            access_method=f"{acq_type} from {url}",
            status="pending",
        )
        session.add(ds)
        created.append(ds)
    session.commit()
    for ds in created:
        session.refresh(ds)
    return created


def _default_plan_builder(batch_id: str, ds_dicts: list[dict[str, Any]]) -> BatchExecutionPlan:
    tasks: list[BatchTaskPlanItem] = []
    for d in ds_dicts:
        is_build = d["acquisition_type"] == "code_build"
        tasks.append(
            BatchTaskPlanItem(
                dataset_id=d["dataset_id"],
                slug=d["slug"],
                branch_type="code_build" if is_build else "direct_download",
                source_url=d["access_url"],
                download_tool="gitpython" if is_build else "httpx",
                expected_extensions=[".csv"],
                target_mirror_dir=f"/ts_dataset_mirror/datasets/{d['slug']}/",
                plan_rationale="测试批次计划",
            )
        )
    return BatchExecutionPlan(batch_id=batch_id, tasks=tasks)


def _write_csv_artifact(plan_item: BatchTaskPlanItem, staging_dir: Path) -> AcquireArtifact:
    target = staging_dir / plan_item.slug / f"{plan_item.slug}.csv"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(f"ts,val\n2025-01-01,{plan_item.dataset_id}.0\n", encoding="utf-8")
    return AcquireArtifact(
        dataset_id=plan_item.dataset_id,
        slug=plan_item.slug,
        local_path=target,
        tool_used=plan_item.download_tool,
        branch_type=plan_item.branch_type,
    )


# ---------------------------------------------------------------------------
# 1. [正常输入] EP：4 成功 + 1 持续失败完整闭环、双分支混合与单事务直调
# ---------------------------------------------------------------------------


def test_tc_t44_ep_001_four_succeed_one_fails_three_times_strong_sync(db_session: Session, tmp_path: Path) -> None:
    """TC-T44-EP-001 [EP/正常输入] 4成功+1持续失败批次：失败项精确重试3次并单事务强同步三方文档与catalog.json。"""
    datasets = _seed_pending_datasets(
        db_session,
        [
            ("ETTh1", "direct_download", "https://files.example.org/etth1.csv"),
            ("ETTh2", "direct_download", "https://files.example.org/etth2.csv"),
            ("Weather", "direct_download", "https://files.example.org/weather.csv"),
            ("Traffic", "direct_download", "https://files.example.org/traffic.csv"),
            ("BrokenDS", "direct_download", "https://files.example.org/broken.csv"),
        ],
    )
    broken_id = datasets[4].dataset_id
    assert broken_id is not None

    attempts: dict[int, int] = defaultdict(int)

    def _fake_download(plan_item: BatchTaskPlanItem, staging_dir: Path, _proxy_cfg: Any) -> AcquireArtifact:
        attempts[plan_item.dataset_id] += 1
        if plan_item.dataset_id == broken_id:
            raise AcquireError("HTTP 404 Not Found on mirror source")
        return _write_csv_artifact(plan_item, staging_dir)

    storage = _FakeStorage()
    staging_dir = tmp_path / "staging"
    docs_dir = tmp_path / "docs"
    ckpt_db = tmp_path / "checkpoints.sqlite"

    summary = run_batch(
        "batch_20261230_001",
        [d.dataset_id for d in datasets if d.dataset_id is not None],
        db=db_session,
        storage=storage,
        ai_client=_PlanAI(_default_plan_builder),
        staging_dir=staging_dir,
        local_docs_dir=docs_dir,
        checkpoint_db_path=ckpt_db,
        direct_downloader=_fake_download,
    )

    assert isinstance(summary, BatchRunSummary)
    assert summary.gate_blocked is False
    assert summary.status == "completed" and summary.staging_cleared
    assert len(summary.succeeded_ids) == 4
    assert summary.failed_ids == [broken_id]
    assert attempts[broken_id] == 3  # 精确重试 3 次，不多不少

    # 验证 4 份成功落库并上传网盘
    for ds in datasets[:4]:
        db_session.refresh(ds)
        assert ds.status == "downloaded"
        assert ds.mirror_path in storage.files
        assert ds.file_size > 0
        assert len(ds.sha256) == 64

    # 验证失败项 DB + FAILURE_LOGS 非空 item_id / failed_at
    broken_ds = db_session.get(Dataset, broken_id)
    assert broken_ds is not None and broken_ds.status == "failed"
    assert broken_ds.mirror_path == ""
    logs = list(db_session.exec(select(FailureLog).where(FailureLog.dataset_id == broken_id)).all())
    assert len(logs) == 1
    assert logs[0].item_id is not None and logs[0].item_id > 0
    assert logs[0].retry_count == 3
    assert logs[0].failed_at is not None
    assert "404" in logs[0].error_reason

    # 验证三份本地 Markdown 与远端 OpenList 100% 同步
    downloads_md = (docs_dir / "数据下载文档.md").read_text(encoding="utf-8")
    failures_md = (docs_dir / "失败记录.md").read_text(encoding="utf-8")
    manifest_md = (docs_dir / "数据集清单.md").read_text(encoding="utf-8")
    for ok_name in ("ETTh1", "ETTh2", "Weather", "Traffic"):
        assert ok_name in downloads_md
    assert "BrokenDS" not in downloads_md
    assert "BrokenDS" in failures_md
    assert "BrokenDS" in manifest_md
    assert "/ts_dataset_mirror/catalog.json" in storage.files
    assert "/ts_dataset_mirror/docs/失败记录.md" in storage.files


def test_tc_t44_ep_002_mixed_direct_and_code_build_branches_both_execute(db_session: Session, tmp_path: Path) -> None:
    """TC-T44-EP-002 [EP/正常输入] 同批次混合 direct_download 与 code_build 双分支各自路由执行并落盘。"""
    datasets = _seed_pending_datasets(
        db_session,
        [
            ("Solar", "direct_download", "https://files.example.org/solar.csv"),
            ("CustomBuild", "code_build", "https://github.com/org/custom-ts.git"),
        ],
    )
    called_branches: list[tuple[str, str]] = []

    def _dl(item: BatchTaskPlanItem, staging: Path, _p: Any) -> AcquireArtifact:
        called_branches.append(("direct", item.slug))
        return _write_csv_artifact(item, staging)

    def _build(item: BatchTaskPlanItem, staging: Path, _p: Any, _ai: Any) -> AcquireArtifact:
        called_branches.append(("build", item.slug))
        return _write_csv_artifact(item, staging)

    storage = _FakeStorage()
    summary = run_batch(
        "batch_mixed_002",
        [d.dataset_id for d in datasets if d.dataset_id is not None],
        db=db_session,
        storage=storage,
        ai_client=_PlanAI(_default_plan_builder),
        staging_dir=tmp_path / "staging",
        local_docs_dir=tmp_path / "docs",
        checkpoint_db_path=tmp_path / "ckpt.sqlite",
        direct_downloader=_dl,
        code_builder=_build,
    )

    assert len(summary.succeeded_ids) == 2
    assert summary.failed_ids == []
    assert called_branches == [("direct", "solar"), ("build", "custombuild")]
    items = list(db_session.exec(select(BatchItem).where(BatchItem.batch_id == "batch_mixed_002")).all())
    assert {i.branch_type for i in items} == {"direct_download", "code_build"}
    assert all(i.checkpoint_ok for i in items)


def test_tc_t44_ep_003_record_terminal_failure_direct_seam_syncs_all(db_session: Session, tmp_path: Path) -> None:
    """TC-T44-EP-003 [EP/正常输入] 直接调用 record_terminal_failure 单事务写库并同步失败记录与主干清单。"""
    ds = _seed_pending_datasets(db_session, [("PEMS08", "direct_download", "https://files.example.org/pems08.csv")])[0]
    assert ds.dataset_id is not None
    job = BatchJob(batch_id="batch_direct_fail", thread_id="lg_direct_fail", target_size=1, status="running")
    db_session.add(job)
    db_session.flush()
    item = BatchItem(batch_id="batch_direct_fail", dataset_id=ds.dataset_id, branch_type="direct_download")
    db_session.add(item)
    db_session.commit()
    db_session.refresh(item)
    assert item.item_id is not None

    storage = _FakeStorage()
    dto = record_terminal_failure(
        dataset_id=ds.dataset_id,
        item_id=item.item_id,
        error_reason="连续 3 次校验失败：目标为 HTML 错误页",
        retry_count=3,
        db=db_session,
        storage=storage,
        local_docs_dir=tmp_path / "docs",
    )

    assert isinstance(dto, FailureLogDTO)
    assert dto.item_id == item.item_id
    assert dto.retry_count == 3
    db_session.refresh(ds)
    db_session.refresh(item)
    assert ds.status == "failed"
    assert item.checkpoint_ok is False
    assert item.retry_count == 3
    assert "/ts_dataset_mirror/docs/失败记录.md" in storage.files


def test_tc_t44_bva_001_single_item_batch_boundary(db_session: Session, tmp_path: Path) -> None:
    """TC-T44-BVA-001 [BVA/边界值] 单条 1 份数据集最小批次边界正常完成且已自动释放暂存。"""
    ds = _seed_pending_datasets(db_session, [("MiniTS", "direct_download", "https://files.example.org/mini.csv")])[0]
    assert ds.dataset_id is not None
    storage = _FakeStorage()
    summary = run_batch(
        "batch_single_001",
        [ds.dataset_id],
        db=db_session,
        storage=storage,
        ai_client=_PlanAI(_default_plan_builder),
        staging_dir=tmp_path / "staging",
        local_docs_dir=tmp_path / "docs",
        checkpoint_db_path=tmp_path / "ckpt.sqlite",
        direct_downloader=lambda item, st, _p: _write_csv_artifact(item, st),
    )
    assert summary.succeeded_ids == [ds.dataset_id]
    assert summary.status == "completed" and summary.staging_cleared


# ---------------------------------------------------------------------------
# 2. [信息缺失] EP/BVA：空异常消息不编造错误码或虚假路径；缺失 ID 拒写
# ---------------------------------------------------------------------------


def test_tc_t44_ep_004_empty_exception_message_uses_safe_fallback_no_fabrication(
    db_session: Session, tmp_path: Path
) -> None:
    """TC-T44-EP-004 [EP/信息缺失] 抛出无消息空异常时如实记录兜底摘要与时间戳，不编造错误码或网盘路径。"""
    ds = _seed_pending_datasets(db_session, [("SilentFail", "direct_download", "https://files.example.org/s.csv")])[0]
    assert ds.dataset_id is not None

    def _silent_fail(_item: BatchTaskPlanItem, _st: Path, _p: Any) -> AcquireArtifact:
        raise RuntimeError("")

    storage = _FakeStorage()
    summary = run_batch(
        "batch_silent_001",
        [ds.dataset_id],
        db=db_session,
        storage=storage,
        ai_client=_PlanAI(_default_plan_builder),
        staging_dir=tmp_path / "staging",
        local_docs_dir=tmp_path / "docs",
        checkpoint_db_path=tmp_path / "ckpt.sqlite",
        direct_downloader=_silent_fail,
    )

    assert summary.failed_ids == [ds.dataset_id]
    db_session.refresh(ds)
    assert ds.status == "failed"
    assert ds.mirror_path == ""
    assert ds.file_size == 0
    log = db_session.exec(select(FailureLog).where(FailureLog.dataset_id == ds.dataset_id)).one()
    assert len(log.error_reason.strip()) > 0
    assert log.failed_at is not None


def test_tc_t44_bva_002_missing_dataset_or_item_id_rejected(db_session: Session, tmp_path: Path) -> None:
    """TC-T44-BVA-002 [BVA/信息缺失] record_terminal_failure 传入不存在 dataset_id 或 item_id 时拒写报错。"""
    storage = _FakeStorage()
    with pytest.raises(ValueError, match="不存在"):
        record_terminal_failure(
            dataset_id=99999,
            item_id=88888,
            error_reason="boom",
            retry_count=3,
            db=db_session,
            storage=storage,
            local_docs_dir=tmp_path / "docs",
        )
    assert list(db_session.exec(select(FailureLog)).all()) == []


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：三方跨文档状态 100% 一致；校验失败拦截；外键语义冲突
# ---------------------------------------------------------------------------


def test_tc_t44_dt_001_zero_state_contradiction_across_db_docs_and_remote_catalog(
    db_session: Session, tmp_path: Path
) -> None:
    """TC-T44-DT-001 [DT/信息矛盾] 断言 DB、失败记录.md、数据集清单.md、数据下载文档.md 与远端 catalog.json 状态 100% 一致。"""
    datasets = _seed_pending_datasets(
        db_session,
        [
            ("GoodA", "direct_download", "https://files.example.org/a.csv"),
            ("BadB", "direct_download", "https://files.example.org/b.csv"),
        ],
    )
    bad_id = datasets[1].dataset_id
    assert bad_id is not None

    def _dl(item: BatchTaskPlanItem, st: Path, _p: Any) -> AcquireArtifact:
        if item.dataset_id == bad_id:
            raise AcquireError("源站返回 403 Forbidden")
        return _write_csv_artifact(item, st)

    storage = _FakeStorage()
    docs_dir = tmp_path / "docs"
    run_batch(
        "batch_consistency_001",
        [d.dataset_id for d in datasets if d.dataset_id is not None],
        db=db_session,
        storage=storage,
        ai_client=_PlanAI(_default_plan_builder),
        staging_dir=tmp_path / "staging",
        local_docs_dir=docs_dir,
        checkpoint_db_path=tmp_path / "ckpt.sqlite",
        direct_downloader=_dl,
    )

    remote_catalog = json.loads(storage.files["/ts_dataset_mirror/catalog.json"].decode("utf-8"))
    by_name = {d["name"]: d for d in remote_catalog["datasets"]}
    assert remote_catalog["total_datasets"] == 2
    assert remote_catalog["downloaded_count"] == 1
    assert by_name["GoodA"]["status"] == "downloaded"
    assert by_name["BadB"]["status"] == "failed"
    assert by_name["BadB"]["mirror_path"] == ""

    remote_failures = storage.files["/ts_dataset_mirror/docs/失败记录.md"].decode("utf-8")
    remote_manifest = storage.files["/ts_dataset_mirror/docs/数据集清单.md"].decode("utf-8")
    remote_downloads = storage.files["/ts_dataset_mirror/docs/数据下载文档.md"].decode("utf-8")
    assert "BadB" in remote_failures and "GoodA" not in remote_failures
    assert "| BadB |" in remote_manifest and "failed" in remote_manifest
    assert "GoodA" in remote_downloads and "BadB" not in remote_downloads


def test_tc_t44_dt_002_verification_failure_retries_three_times_without_uploading(
    db_session: Session, tmp_path: Path
) -> None:
    """TC-T44-DT-002 [DT/信息矛盾] 下载落盘为伪装 HTML 导致检查点连续 3 次校验失败时绝不上传网盘并同步失败记录。"""
    ds = _seed_pending_datasets(db_session, [("FakeHtmlDS", "direct_download", "https://files.example.org/f.csv")])[0]
    assert ds.dataset_id is not None
    calls = 0

    def _html_dl(item: BatchTaskPlanItem, st: Path, _p: Any) -> AcquireArtifact:
        nonlocal calls
        calls += 1
        fp = st / item.slug / f"{item.slug}.csv"
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_text("<!DOCTYPE html><html><body>Login Required</body></html>", encoding="utf-8")
        return AcquireArtifact(
            dataset_id=item.dataset_id, slug=item.slug, local_path=fp, tool_used="httpx", branch_type="direct_download"
        )

    storage = _FakeStorage()
    summary = run_batch(
        "batch_html_fail",
        [ds.dataset_id],
        db=db_session,
        storage=storage,
        ai_client=_PlanAI(_default_plan_builder),
        staging_dir=tmp_path / "staging",
        local_docs_dir=tmp_path / "docs",
        checkpoint_db_path=tmp_path / "ckpt.sqlite",
        direct_downloader=_html_dl,
    )

    assert calls == 3
    assert summary.failed_ids == [ds.dataset_id]
    assert not any("/datasets/fakehtmlds/" in p for p in storage.files)
    log = db_session.exec(select(FailureLog).where(FailureLog.dataset_id == ds.dataset_id)).one()
    assert "HTML" in log.error_reason


def test_tc_t44_dt_003_mismatched_item_and_dataset_id_rejected(db_session: Session, tmp_path: Path) -> None:
    """TC-T44-DT-003 [DT/信息矛盾] item_id 归属数据集与传入 dataset_id 矛盾时拒绝写入防止脏台账。"""
    ds1, ds2 = _seed_pending_datasets(
        db_session,
        [
            ("DS1", "direct_download", "https://files.example.org/1.csv"),
            ("DS2", "direct_download", "https://files.example.org/2.csv"),
        ],
    )
    assert ds1.dataset_id is not None and ds2.dataset_id is not None
    job = BatchJob(batch_id="batch_mismatch", thread_id="lg_mismatch", target_size=1, status="running")
    db_session.add(job)
    db_session.flush()
    item = BatchItem(batch_id="batch_mismatch", dataset_id=ds1.dataset_id, branch_type="direct_download")
    db_session.add(item)
    db_session.commit()
    db_session.refresh(item)
    assert item.item_id is not None

    with pytest.raises(ValueError, match="不匹配|归属"):
        record_terminal_failure(
            dataset_id=ds2.dataset_id,
            item_id=item.item_id,
            error_reason="mismatch",
            retry_count=3,
            db=db_session,
            storage=_FakeStorage(),
            local_docs_dir=tmp_path / "docs",
        )


# ---------------------------------------------------------------------------
# 4. [异常输出] EG 错误推测：乱码/控制符/超长异常与非预期异常隔离，绝不中断其余检查点
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw_err",
    [
        b"\xff\xfe\x00broken bytes\x07stderr",
        "ANSI \x1b[31mred\x1b[0m\x00null\x08bell",
        "pipe | break\n| second | line",
        "X" * 5000,
    ],
)
def test_tc_t44_eg_001_sanitize_abnormal_error_messages(raw_err: object) -> None:
    """TC-T44-EG-001 [EG/异常输出] 乱码字节、控制符、表格破坏符与 5000 字符超长异常均被清洗至安全 UTF-8 ≤1024 字符。"""
    cleaned = sanitize_error_reason(raw_err)
    assert isinstance(cleaned, str)
    assert 1 <= len(cleaned) <= 1024
    assert "\x00" not in cleaned
    assert "\x07" not in cleaned
    cleaned.encode("utf-8")


def test_tc_t44_eg_002_unexpected_exception_on_one_item_does_not_abort_siblings(
    db_session: Session, tmp_path: Path
) -> None:
    """TC-T44-EG-002 [EG/异常输出] 第 2 份检查点抛出未预料异常（含控制符）时仅影响自身，其余 4 份正常完成。"""
    datasets = _seed_pending_datasets(
        db_session,
        [
            ("OK1", "direct_download", "https://files.example.org/1.csv"),
            ("Crash2", "direct_download", "https://files.example.org/2.csv"),
            ("OK3", "direct_download", "https://files.example.org/3.csv"),
            ("OK4", "direct_download", "https://files.example.org/4.csv"),
            ("OK5", "direct_download", "https://files.example.org/5.csv"),
        ],
    )
    crash_id = datasets[1].dataset_id
    assert crash_id is not None

    def _dl(item: BatchTaskPlanItem, st: Path, _p: Any) -> AcquireArtifact:
        if item.dataset_id == crash_id:
            raise KeyError("unexpected\x00\x07 | garbled\n" + "E" * 2000)
        return _write_csv_artifact(item, st)

    storage = _FakeStorage()
    summary = run_batch(
        "batch_eg_isolate",
        [d.dataset_id for d in datasets if d.dataset_id is not None],
        db=db_session,
        storage=storage,
        ai_client=_PlanAI(_default_plan_builder),
        staging_dir=tmp_path / "staging",
        local_docs_dir=tmp_path / "docs",
        checkpoint_db_path=tmp_path / "ckpt.sqlite",
        direct_downloader=_dl,
    )

    assert len(summary.succeeded_ids) == 4
    assert summary.failed_ids == [crash_id]
    log = db_session.exec(select(FailureLog).where(FailureLog.dataset_id == crash_id)).one()
    assert len(log.error_reason) <= 1024
    assert "\x00" not in log.error_reason


# ---------------------------------------------------------------------------
# 5. [服务超时] ST 状态转换：前2次超时第3次恢复 / 第1次超时第2次恢复 / 连续3次超时 / 上传瞬时故障恢复
#    模拟范围：FakeAcquirer 按调用序号抛 TimeoutError/AcquireTimeoutError + 内存 FakeStorageAdapter，不涉外网
# ---------------------------------------------------------------------------


def test_tc_t44_st_001_fail_twice_then_succeed_on_third_attempt(db_session: Session, tmp_path: Path) -> None:
    """TC-T44-ST-001 [ST/服务超时] 模拟范围：FakeAcquirer 前2次抛TimeoutError、第3次成功→零失败日志且下载成功。"""
    ds = _seed_pending_datasets(db_session, [("Flaky2", "direct_download", "https://files.example.org/flaky2.csv")])[0]
    assert ds.dataset_id is not None
    calls = 0

    def _flaky(item: BatchTaskPlanItem, st: Path, _p: Any) -> AcquireArtifact:
        nonlocal calls
        calls += 1
        if calls <= 2:
            raise TimeoutError(f"attempt {calls} timed out")
        return _write_csv_artifact(item, st)

    storage = _FakeStorage()
    summary = run_batch(
        "batch_st_recover2",
        [ds.dataset_id],
        db=db_session,
        storage=storage,
        ai_client=_PlanAI(_default_plan_builder),
        staging_dir=tmp_path / "staging",
        local_docs_dir=tmp_path / "docs",
        checkpoint_db_path=tmp_path / "ckpt.sqlite",
        direct_downloader=_flaky,
    )

    assert calls == 3
    assert summary.succeeded_ids == [ds.dataset_id]
    assert summary.failed_ids == []
    assert list(db_session.exec(select(FailureLog)).all()) == []
    item = db_session.exec(select(BatchItem).where(BatchItem.dataset_id == ds.dataset_id)).one()
    assert item.checkpoint_ok is True
    assert item.retry_count == 2


def test_tc_t44_st_002_fail_once_then_succeed_on_second_attempt(db_session: Session, tmp_path: Path) -> None:
    """TC-T44-ST-002 [ST/服务超时] 模拟范围：FakeAcquirer 第1次超时第2次成功→总调用2次、retry_count=1、零失败日志。"""
    ds = _seed_pending_datasets(db_session, [("Flaky1", "direct_download", "https://files.example.org/flaky1.csv")])[0]
    assert ds.dataset_id is not None
    calls = 0

    def _flaky(item: BatchTaskPlanItem, st: Path, _p: Any) -> AcquireArtifact:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise AcquireTimeoutError("transient timeout on attempt 1")
        return _write_csv_artifact(item, st)

    summary = run_batch(
        "batch_st_recover1",
        [ds.dataset_id],
        db=db_session,
        storage=_FakeStorage(),
        ai_client=_PlanAI(_default_plan_builder),
        staging_dir=tmp_path / "staging",
        local_docs_dir=tmp_path / "docs",
        checkpoint_db_path=tmp_path / "ckpt.sqlite",
        direct_downloader=_flaky,
    )

    assert calls == 2
    assert summary.succeeded_ids == [ds.dataset_id]
    item = db_session.exec(select(BatchItem).where(BatchItem.dataset_id == ds.dataset_id)).one()
    assert item.retry_count == 1
    assert item.checkpoint_ok is True


def test_tc_t44_st_003_three_consecutive_timeouts_stop_and_sync_failure(db_session: Session, tmp_path: Path) -> None:
    """TC-T44-ST-003 [ST/服务超时] 模拟范围：FakeAcquirer 连续3次抛AcquireTimeoutError→精确止步3次并强同步失败。"""
    ds_timeout, ds_ok = _seed_pending_datasets(
        db_session,
        [
            ("AlwaysTimeout", "direct_download", "https://files.example.org/t.csv"),
            ("NextOK", "direct_download", "https://files.example.org/ok.csv"),
        ],
    )
    assert ds_timeout.dataset_id is not None and ds_ok.dataset_id is not None
    timeout_calls = 0

    def _dl(item: BatchTaskPlanItem, st: Path, _p: Any) -> AcquireArtifact:
        nonlocal timeout_calls
        if item.dataset_id == ds_timeout.dataset_id:
            timeout_calls += 1
            raise AcquireTimeoutError(f"upstream read timeout #{timeout_calls}")
        return _write_csv_artifact(item, st)

    storage = _FakeStorage()
    summary = run_batch(
        "batch_st_timeout3",
        [ds_timeout.dataset_id, ds_ok.dataset_id],
        db=db_session,
        storage=storage,
        ai_client=_PlanAI(_default_plan_builder),
        staging_dir=tmp_path / "staging",
        local_docs_dir=tmp_path / "docs",
        checkpoint_db_path=tmp_path / "ckpt.sqlite",
        direct_downloader=_dl,
    )

    assert timeout_calls == 3
    assert summary.failed_ids == [ds_timeout.dataset_id]
    assert summary.succeeded_ids == [ds_ok.dataset_id]
    db_session.refresh(ds_timeout)
    db_session.refresh(ds_ok)
    assert ds_timeout.status == "failed"
    assert ds_ok.status == "downloaded"
    assert "AlwaysTimeout" in storage.files["/ts_dataset_mirror/docs/失败记录.md"].decode("utf-8")


def test_tc_t44_st_004_openlist_upload_transient_failure_recovers_without_tearing(
    db_session: Session, tmp_path: Path
) -> None:
    """TC-T44-ST-004 [ST/服务超时] 模拟范围：FakeStorageAdapter 首轮上传抛 StorageError，重试后无撕裂成功提交。"""
    ds = _seed_pending_datasets(db_session, [("PushRetry", "direct_download", "https://files.example.org/p.csv")])[0]
    assert ds.dataset_id is not None
    storage = _FakeStorage(fail_upload_once_for="pushretry")

    summary = run_batch(
        "batch_st_upload_retry",
        [ds.dataset_id],
        db=db_session,
        storage=storage,
        ai_client=_PlanAI(_default_plan_builder),
        staging_dir=tmp_path / "staging",
        local_docs_dir=tmp_path / "docs",
        checkpoint_db_path=tmp_path / "ckpt.sqlite",
        direct_downloader=lambda item, st, _p: _write_csv_artifact(item, st),
    )

    assert summary.succeeded_ids == [ds.dataset_id]
    assert summary.failed_ids == []
    db_session.refresh(ds)
    assert ds.status == "downloaded"
    assert ds.mirror_path in storage.files
