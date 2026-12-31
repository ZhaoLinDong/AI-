"""T8.2 80 GB 动态容量批次引擎（溢出延后至下一批 + 满 80 GB 或本轮队空自动整批推送）测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：复杂状态机 + 高风险容量门控与强同步加成（目标 12+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, TypeVar

import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel
from sqlmodel import Session, select

from pc_app.db import BatchJob, Dataset, FailureLog, create_db_engine, init_db
from pc_app.main import create_pc_app
from pc_app.pipeline.acquirers import AcquireArtifact, CapacityOverflowError, SizeProbeResult
from pc_app.pipeline.batch_graph import run_batch
from shared.config import ProxyConfig
from shared.openlist_client import RemoteFileMeta, StorageAdapter, StorageError
from shared.schemas import BatchTaskPlanItem

T = TypeVar("T", bound=BaseModel)
PROXY = ProxyConfig(scheme="http", host="127.0.0.1", port=7897, enabled=True)


class _FakeStorage(StorageAdapter):
    def __init__(self, *, fail_slug: str | None = None, transient_slug: str | None = None) -> None:
        self.files: dict[str, bytes] = {}
        self.fail_slug = fail_slug
        self.transient_slug = transient_slug
        self._transient_hits = 0

    def authenticate(self) -> str:
        return "tok"

    def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> RemoteFileMeta:
        if self.fail_slug and f"/{self.fail_slug}/" in remote_path:
            raise StorageError(f"simulated upload failure for {self.fail_slug}")
        if self.transient_slug and f"/{self.transient_slug}/" in remote_path:
            self._transient_hits += 1
            if self._transient_hits == 1:
                raise StorageError("transient openlist timeout")
        data = local_path.read_bytes()
        self.files[remote_path] = data
        return RemoteFileMeta(name=local_path.name, path=remote_path, size=len(data), is_dir=False)

    def get_meta(self, remote_path: str) -> RemoteFileMeta:
        data = self.files[remote_path]
        return RemoteFileMeta(name=Path(remote_path).name, path=remote_path, size=len(data), is_dir=False)

    def list_dir(self, remote_dir: str) -> list[RemoteFileMeta]:
        return []

    def download_to(self, remote_path: str, local_dest: Path) -> Path:
        local_dest.write_bytes(self.files[remote_path])
        return local_dest

    def remove_path(self, remote_dir: str, names: list[str]) -> None:
        pass


class _AutoPlanAI:
    def create(
        self,
        *,
        response_model: type[T],
        messages: list[dict[str, str]],
        max_retries: int = 3,
        temperature: float = 0.0,
    ) -> T:
        import json

        user_payload = json.loads(messages[-1]["content"])
        tasks = [
            {
                "dataset_id": d["dataset_id"],
                "slug": d["slug"],
                "branch_type": "direct_download",
                "source_url": d["access_url"],
                "download_tool": "httpx",
                "expected_extensions": [".csv"],
                "target_mirror_dir": f"/ts_dataset_mirror/datasets/{d['slug']}/",
                "plan_rationale": "capacity test",
            }
            for d in user_payload["datasets"]
        ]
        return response_model.model_validate({"batch_id": user_payload["batch_id"], "tasks": tasks})


def _seed(engine: Any, items: list[tuple[str, str, str]]) -> list[int]:
    ids: list[int] = []
    with Session(engine) as session:
        for slug, name, url in items:
            ds = Dataset(
                slug=slug,
                name=name,
                normalized_name=slug.replace("_", ""),
                acquisition_type="direct_download" if url else "manual_or_unknown",
                access_url=url,
                access_method="direct" if url else "missing",
                status="pending",
            )
            session.add(ds)
            session.flush()
            assert ds.dataset_id is not None
            ids.append(ds.dataset_id)
        session.commit()
    return ids


# ---------------------------------------------------------------------------
# 1. [正常输入 & BVA] 80 GB 阈值切批：前两份 400+450=850<=1000 装入并推网盘，第 3 份 300 超出留待下一批
# ---------------------------------------------------------------------------


def test_tc_t82_bva_001_uploads_before_next_download_and_releases_space(tmp_path: Path) -> None:
    """TC-T82-BVA-001 [BVA/正常输入] 累计 1150B 超过 1000B，逐份提交后释放容量，下一项开始前即可查询前项。"""
    engine = create_db_engine(f"sqlite:///{tmp_path / 'cap1.db'}")
    init_db(engine)
    ds_ids = _seed(
        engine,
        [
            ("ds_a", "DS_A", "https://files.example.org/a.csv"),
            ("ds_b", "DS_B", "https://files.example.org/b.csv"),
            ("ds_c", "DS_C", "https://files.example.org/c.csv"),
        ],
    )
    sizes = {ds_ids[0]: 400, ds_ids[1]: 450, ds_ids[2]: 300}
    downloaded_calls: list[int] = []

    def _probe(item: BatchTaskPlanItem, _proxy: Any) -> SizeProbeResult:
        return SizeProbeResult(estimated_bytes=sizes[item.dataset_id], resolved_url=item.source_url)

    def _dl(item: BatchTaskPlanItem, staging_dir: Path, _proxy: Any) -> AcquireArtifact:
        if downloaded_calls:
            prev = session.get(Dataset, downloaded_calls[-1])
            assert prev.status == "downloaded" and prev.mirror_path in storage.files
            assert not list((tmp_path / "staging").rglob("*.csv"))
        downloaded_calls.append(item.dataset_id)
        fp = staging_dir / item.slug / f"{item.slug}.csv"
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(b"a" * sizes[item.dataset_id])
        return AcquireArtifact(dataset_id=item.dataset_id, slug=item.slug, local_path=fp, tool_used="httpx", branch_type="direct_download")

    storage = _FakeStorage()
    with Session(engine) as session:
        summary = run_batch(
            "batch_cap_1",
            ds_ids,
            db=session,
            storage=storage,
            ai_client=_AutoPlanAI(),
            staging_dir=tmp_path / "staging",
            local_docs_dir=tmp_path / "docs",
            checkpoint_db_path=tmp_path / "ckpt.sqlite",
            proxy_cfg=PROXY,
            direct_downloader=_dl,
            size_prober=_probe,
            max_batch_bytes=1000,
        )
        assert summary.status == "completed" and summary.staging_cleared
        assert summary.succeeded_ids == downloaded_calls == ds_ids
        assert summary.deferred_ids == []
        assert summary.staged_bytes == 0
        for ds_id in ds_ids:
            ds = session.get(Dataset, ds_id)
            assert ds.status == "downloaded" and ds.mirror_path in storage.files
        job = session.get(BatchJob, "batch_cap_1")
        assert job is not None
        assert job.max_batch_bytes == 1000
        assert job.staged_bytes == 0
    engine.dispose()


def test_incident_probe_error_is_isolated(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    engine = create_db_engine(f"sqlite:///{tmp_path / 'worker.db'}")
    init_db(engine)
    ids = _seed(engine, [("one", "One", "https://example.org/one.csv")])
    app = create_pc_app(engine=engine, workspace_dir=tmp_path, storage=_FakeStorage(),
                        ai_client=_AutoPlanAI(), enable_scheduler=False)

    def broken_probe(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("probe interrupted")

    monkeypatch.setattr("pc_app.pipeline.batch_graph.probe_remote_size", broken_probe)
    client = TestClient(app)
    response = client.post("/api/batches/trigger", json={"dataset_ids": ids})
    assert response.status_code == 202
    assert client.get("/api/batches").json()["batches"][0]["status"] == "completed"
    assert "probe interrupted" in client.get("/api/failures").json()["items"][0]["error_reason"]
    assert "probe_capacity" in client.get("/api/pipeline/state").json()["failed_stages"]
    engine.dispose()


@pytest.mark.parametrize("outage", ["transient", "persistent"])
def test_incident_failure_sync_does_not_abort_queue(tmp_path: Path, outage: str) -> None:
    class OfflineStorage(_FakeStorage):
        attempts = 0

        def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> RemoteFileMeta:
            self.attempts += 1
            if self.attempts == 1 or outage == "persistent":
                raise StorageError("OpenList 请求超时")
            return super().upload_file(local_path, remote_path, verify_size=verify_size)

    engine = create_db_engine(f"sqlite:///{tmp_path / 'test.db'}")
    init_db(engine)
    ids = _seed(engine, [("blocked", "Blocked", "https://physionet.org/content/x/"),
                         ("good", "Good", "https://example.org/good.csv")])
    storage = OfflineStorage()
    attempted = []

    def download(item: BatchTaskPlanItem, staging: Path, proxy: Any) -> AcquireArtifact:
        attempted.append(item.dataset_id)
        file = staging / "good.csv"
        file.write_bytes(b"time,value\n1,2\n")
        return AcquireArtifact(dataset_id=item.dataset_id, slug=item.slug, local_path=file,
                               branch_type="direct_download", tool_used="httpx")

    with Session(engine) as session:
        result = run_batch("batch_sync", ids, db=session, storage=storage, ai_client=_AutoPlanAI(),
                           staging_dir=tmp_path / "staging", local_docs_dir=tmp_path / "docs",
                           checkpoint_db_path=tmp_path / "ckpt.sqlite", direct_downloader=download)
        assert attempted == ids[1:]
        assert result.pending_doc_sync == (outage == "persistent")
        assert result.succeeded_ids == (ids[1:] if outage == "transient" else [])
        assert len(session.exec(select(FailureLog)).all()) == len(result.failed_ids)
        assert session.get(BatchJob, "batch_sync").status != "running"
        if outage == "transient":
            assert "Blocked" in storage.files["/ts_dataset_mirror/docs/失败记录.md"].decode()
        else:
            assert list((tmp_path / "staging").rglob("good.csv"))
    engine.dispose()


def test_tc_t82_ep_001_queue_drain_under_capacity_auto_flushes_all_items(tmp_path: Path) -> None:
    """TC-T82-EP-001 [EP/正常输入] 本轮队列总大小（600B）未满上限（1000B）时，队列下载完毕自动整批推送百度网盘。"""
    engine = create_db_engine(f"sqlite:///{tmp_path / 'cap2.db'}")
    init_db(engine)
    ds_ids = _seed(
        engine,
        [
            ("small_1", "Small1", "https://files.example.org/s1.csv"),
            ("small_2", "Small2", "https://files.example.org/s2.csv"),
        ],
    )

    def _dl(item: BatchTaskPlanItem, staging_dir: Path, _proxy: Any) -> AcquireArtifact:
        fp = staging_dir / item.slug / f"{item.slug}.csv"
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(b"b" * 300)
        return AcquireArtifact(dataset_id=item.dataset_id, slug=item.slug, local_path=fp, tool_used="httpx", branch_type="direct_download")

    storage = _FakeStorage()
    with Session(engine) as session:
        summary = run_batch(
            "batch_cap_drain",
            ds_ids,
            db=session,
            storage=storage,
            ai_client=_AutoPlanAI(),
            staging_dir=tmp_path / "staging",
            local_docs_dir=tmp_path / "docs",
            checkpoint_db_path=tmp_path / "ckpt.sqlite",
            direct_downloader=_dl,
            size_prober=lambda it, _p: SizeProbeResult(estimated_bytes=300, resolved_url=it.source_url),
            max_batch_bytes=1000,
        )
        assert summary.succeeded_ids == ds_ids
        assert summary.deferred_ids == []
        assert summary.staged_bytes == 0
        assert "/ts_dataset_mirror/catalog.json" in storage.files
    engine.dispose()


def test_tc_t82_ep_002_dynamic_queue_supports_more_than_5_small_datasets_in_one_batch(tmp_path: Path) -> None:
    """TC-T82-EP-002 [EP/正常输入] 取消固定 5 份上限：6 份小数据集总计 600B <= 1000B 可在单批内全部处理并推送。"""
    engine = create_db_engine(f"sqlite:///{tmp_path / 'cap6.db'}")
    init_db(engine)
    ds_ids = _seed(engine, [(f"mini_{i}", f"Mini{i}", f"https://files.example.org/m{i}.csv") for i in range(1, 7)])

    def _dl(item: BatchTaskPlanItem, staging_dir: Path, _proxy: Any) -> AcquireArtifact:
        fp = staging_dir / item.slug / f"{item.slug}.csv"
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(b"c" * 100)
        return AcquireArtifact(dataset_id=item.dataset_id, slug=item.slug, local_path=fp, tool_used="httpx", branch_type="direct_download")

    storage = _FakeStorage()
    with Session(engine) as session:
        summary = run_batch(
            "batch_cap_6",
            ds_ids,
            db=session,
            storage=storage,
            ai_client=_AutoPlanAI(),
            staging_dir=tmp_path / "staging",
            local_docs_dir=tmp_path / "docs",
            checkpoint_db_path=tmp_path / "ckpt.sqlite",
            direct_downloader=_dl,
            max_batch_bytes=1000,
        )
        assert len(summary.succeeded_ids) == 6
        assert summary.staged_bytes == 0
    engine.dispose()


# ---------------------------------------------------------------------------
# 2. [信息缺失] EP：体积探测未知（None）时仍按实测落盘字节累加并在超限时延后
# ---------------------------------------------------------------------------


def test_tc_t82_ep_003_unknown_probe_size_reuses_released_capacity(tmp_path: Path) -> None:
    """TC-T82-EP-003 [EP/信息缺失] 探测返回 None 时按实际产出字节判断：第 1 份 700B 落盘，第 2 份 400B 使用已释放的容量。"""
    engine = create_db_engine(f"sqlite:///{tmp_path / 'cap_unk.db'}")
    init_db(engine)
    ds_ids = _seed(
        engine,
        [
            ("u1", "U1", "https://files.example.org/u1.csv"),
            ("u2", "U2", "https://files.example.org/u2.csv"),
        ],
    )
    sizes = {ds_ids[0]: 700, ds_ids[1]: 400}

    def _dl(item: BatchTaskPlanItem, staging_dir: Path, _proxy: Any) -> AcquireArtifact:
        fp = staging_dir / item.slug / f"{item.slug}.csv"
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(b"z" * sizes[item.dataset_id])
        return AcquireArtifact(dataset_id=item.dataset_id, slug=item.slug, local_path=fp, tool_used="httpx", branch_type="direct_download")

    storage = _FakeStorage()
    with Session(engine) as session:
        summary = run_batch(
            "batch_cap_unk",
            ds_ids,
            db=session,
            storage=storage,
            ai_client=_AutoPlanAI(),
            staging_dir=tmp_path / "staging",
            local_docs_dir=tmp_path / "docs",
            checkpoint_db_path=tmp_path / "ckpt.sqlite",
            direct_downloader=_dl,
            size_prober=lambda it, _p: SizeProbeResult(estimated_bytes=None, resolved_url=it.source_url),
            max_batch_bytes=1000,
        )
        assert summary.succeeded_ids == ds_ids
        assert not summary.deferred_ids and summary.staged_bytes == 0
        assert session.get(Dataset, ds_ids[1]).status == "downloaded"
    engine.dispose()


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT：单份数据集本身 > max_batch_bytes 直接记失败不死循环；受限域名免重试直记失败
# ---------------------------------------------------------------------------


def test_tc_t82_dt_001_single_oversized_and_restricted_datasets_fail_fast_without_blocking_others(tmp_path: Path) -> None:
    """TC-T82-DT-001 [DT/信息矛盾] 单份本身超 80 GB 上限或命中 PhysioNet 登录墙，直接记失败写入 FAILURE_LOGS 且继续处理后续正常项。"""
    engine = create_db_engine(f"sqlite:///{tmp_path / 'cap_dt.db'}")
    init_db(engine)
    ds_ids = _seed(
        engine,
        [
            ("giant", "GiantDS", "https://files.example.org/giant.csv"),
            ("eicu", "eICU", "https://physionet.org/content/eicu-crd/2.0/"),
            ("ok_ds", "OkDS", "https://files.example.org/ok.csv"),
        ],
    )

    def _probe(item: BatchTaskPlanItem, _proxy: Any) -> SizeProbeResult:
        if item.slug == "giant":
            return SizeProbeResult(estimated_bytes=2000, resolved_url=item.source_url)
        if item.slug == "eicu":
            return SizeProbeResult(estimated_bytes=None, restricted_reason="受限实名医学库（PhysioNet），需登录后人工获取")
        return SizeProbeResult(estimated_bytes=200, resolved_url=item.source_url)

    def _dl(item: BatchTaskPlanItem, staging_dir: Path, _proxy: Any) -> AcquireArtifact:
        fp = staging_dir / item.slug / f"{item.slug}.csv"
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(b"k" * 200)
        return AcquireArtifact(dataset_id=item.dataset_id, slug=item.slug, local_path=fp, tool_used="httpx", branch_type="direct_download")

    storage = _FakeStorage()
    with Session(engine) as session:
        summary = run_batch(
            "batch_cap_dt",
            ds_ids,
            db=session,
            storage=storage,
            ai_client=_AutoPlanAI(),
            staging_dir=tmp_path / "staging",
            local_docs_dir=tmp_path / "docs",
            checkpoint_db_path=tmp_path / "ckpt.sqlite",
            direct_downloader=_dl,
            size_prober=_probe,
            max_batch_bytes=1000,
        )
        assert summary.failed_ids == [ds_ids[0], ds_ids[1]]
        assert summary.succeeded_ids == [ds_ids[2]]
        logs = list(session.exec(select(FailureLog)).all())
        assert len(logs) == 2
        assert any("上限" in log.error_reason for log in logs)
        assert any("PhysioNet" in log.error_reason for log in logs)
    engine.dispose()


# ---------------------------------------------------------------------------
# 4. [异常输出 & 服务超时] EG / ST：整批推送时单份上传失败隔离；瞬时超时重试恢复
# ---------------------------------------------------------------------------


def test_tc_t82_eg_st_001_batch_flush_isolates_single_upload_failure_and_recovers_transient_timeout(tmp_path: Path) -> None:
    """TC-T82-EG-ST-001 [EG/ST] 模拟范围：FakeStorageAdapter 模拟 1 份持续上传失败、1 份瞬时失败后恢复→成功项不丢失，失败项记 FAILURE_LOGS。"""
    engine = create_db_engine(f"sqlite:///{tmp_path / 'cap_st.db'}")
    init_db(engine)
    ds_ids = _seed(
        engine,
        [
            ("good_1", "Good1", "https://files.example.org/g1.csv"),
            ("bad_up", "BadUp", "https://files.example.org/bad.csv"),
        ],
    )

    def _dl(item: BatchTaskPlanItem, staging_dir: Path, _proxy: Any) -> AcquireArtifact:
        fp = staging_dir / item.slug / f"{item.slug}.csv"
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(b"d" * 200)
        return AcquireArtifact(dataset_id=item.dataset_id, slug=item.slug, local_path=fp, tool_used="httpx", branch_type="direct_download")

    storage = _FakeStorage(fail_slug="bad_up", transient_slug="good_1")
    with Session(engine) as session:
        summary = run_batch(
            "batch_cap_st",
            ds_ids,
            db=session,
            storage=storage,
            ai_client=_AutoPlanAI(),
            staging_dir=tmp_path / "staging",
            local_docs_dir=tmp_path / "docs",
            checkpoint_db_path=tmp_path / "ckpt.sqlite",
            direct_downloader=_dl,
            max_batch_bytes=1000,
        )
        assert summary.succeeded_ids == [ds_ids[0]]
        assert summary.failed_ids == [ds_ids[1]]
        assert session.get(Dataset, ds_ids[0]).status == "downloaded"
        assert session.get(Dataset, ds_ids[1]).status == "failed"
    engine.dispose()


def test_tc_t82_ep_004_api_batches_trigger_accepts_more_than_5_actionable_and_reports_80gb_limit(tmp_path: Path) -> None:
    """TC-T82-EP-004 [EP/API] POST /api/batches/trigger 自动选中全部 6 份带链数据集；GET /api/batches 返回 80 GiB 上限。"""
    engine = create_db_engine(f"sqlite:///{tmp_path / 'api_cap.db'}")
    init_db(engine)
    _seed(engine, [(f"url_{i}", f"Url{i}", f"https://files.example.org/{i}.csv") for i in range(1, 7)])
    app = create_pc_app(engine=engine, workspace_dir=tmp_path / "ws", proxy_cfg=PROXY, retry_wait_seconds=0.0)
    client = TestClient(app)

    r_tr = client.post("/api/batches/trigger", json={"dataset_ids": None})
    assert r_tr.status_code == 202
    assert len(r_tr.json()["dataset_ids"]) == 6
    assert r_tr.json()["max_batch_bytes"] == 80 * 1024 * 1024 * 1024

    r_list = client.get("/api/batches")
    assert r_list.status_code == 200
    body = r_list.json()
    assert body["max_batch_bytes"] == 80 * 1024 * 1024 * 1024
    assert body["actionable_pending_count"] == 6
    engine.dispose()

def test_streaming_retained_upload_defer_only_one_then_resume(tmp_path: Path) -> None:
    engine = create_db_engine(f"sqlite:///{tmp_path / 'retained.db'}")
    init_db(engine)
    ids = _seed(engine, [(name, name, f"https://example.org/{name}.csv") for name in ("hold", "big", "tiny")])
    sizes = {"hold": 700, "big": 500, "tiny": 300}
    calls = []
    storage = _FakeStorage(fail_slug="hold")

    def download(item, root, proxy):
        calls.append(item.slug)
        dest = root / item.slug / "source.csv"
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(b"x" * sizes[item.slug])
        return AcquireArtifact(dataset_id=item.dataset_id, slug=item.slug, local_path=dest,
                               tool_used="httpx", branch_type="direct_download")

    with Session(engine) as session:
        kwargs = dict(db=session, storage=storage, ai_client=_AutoPlanAI(), staging_dir=tmp_path / "staging",
                      local_docs_dir=tmp_path / "docs", checkpoint_db_path=tmp_path / "check.sqlite",
                      direct_downloader=download, max_batch_bytes=1000,
                      size_prober=lambda t, _: SizeProbeResult(estimated_bytes=sizes[t.slug], resolved_url=t.source_url))
        result = run_batch("first", ids, **kwargs)
        assert result.failed_ids == ids[:1] and result.staged_bytes == 700
        assert result.deferred_ids == ids[1:2] and result.succeeded_ids == ids[2:]
        assert calls == ["hold", "tiny"]
        storage.fail_slug = None
        result = run_batch("second", ids[:2], **kwargs)
        assert result.succeeded_ids == ids[:2] and result.staging_cleared
        assert calls == ["hold", "tiny", "big"]
    engine.dispose()


def test_streaming_verifier_exception_and_failed_download_leave_next_item_clean(tmp_path: Path) -> None:
    from pc_app.pipeline.acquirers import verify_checkpoint

    engine = create_db_engine(f"sqlite:///{tmp_path / 'bad.db'}")
    init_db(engine)
    ids = _seed(engine, [(name, name, f"https://example.org/{name}.csv") for name in ("bad", "broken", "ok")])

    def download(item, root, proxy):
        dest = root / item.slug / "source.csv"
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(b"123")
        if item.slug == "broken":
            raise TimeoutError("read timeout")
        return AcquireArtifact(dataset_id=item.dataset_id, slug=item.slug, local_path=dest,
                               tool_used="httpx", branch_type="direct_download")

    def verify(art, extensions):
        if art.slug == "bad":
            raise ValueError("broken file")
        return verify_checkpoint(art, extensions)

    with Session(engine) as session:
        summary = run_batch("errors", ids, db=session, storage=_FakeStorage(), ai_client=_AutoPlanAI(),
                            staging_dir=tmp_path / "staging", local_docs_dir=tmp_path / "docs",
                            checkpoint_db_path=tmp_path / "c.sqlite", direct_downloader=download,
                            max_batch_bytes=3, verifier=verify)
        assert summary.failed_ids == ids[:2] and summary.succeeded_ids == ids[2:]
        assert summary.staging_cleared and not list((tmp_path / "staging").iterdir())
    engine.dispose()


def test_streaming_migrate_legacy_status_preserves_children(tmp_path: Path) -> None:
    engine = create_db_engine(f"sqlite:///{tmp_path / 'legacy.db'}")
    with engine.begin() as conn:
        conn.exec_driver_sql("""CREATE TABLE batch_jobs (
            batch_id TEXT PRIMARY KEY, status TEXT CHECK (status IN ('planning','running','paused_cleanup','completed'))
        )""")
        conn.exec_driver_sql("CREATE TABLE previous (job TEXT REFERENCES batch_jobs(batch_id) ON DELETE CASCADE)")
        conn.exec_driver_sql("INSERT INTO batch_jobs VALUES ('old','running')")
        conn.exec_driver_sql("INSERT INTO previous VALUES ('old')")
    init_db(engine)
    init_db(engine)
    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE batch_jobs SET status='failed'")
        assert conn.exec_driver_sql("SELECT * FROM previous").scalar_one() == "old"
        assert conn.exec_driver_sql("PRAGMA foreign_keys").scalar_one() == 1
        assert not conn.exec_driver_sql("PRAGMA foreign_key_check").fetchall()
    engine.dispose()


def test_streaming_bad_plan_does_not_drop_valid_peer(tmp_path: Path) -> None:
    engine = create_db_engine(f"sqlite:///{tmp_path / 'plan.db'}")
    init_db(engine)
    ids = _seed(engine, [("bad", "Bad", "https://example.org/bad.csv"),
                         ("good", "Good", "https://example.org/good.csv")])

    class BadPlan(_AutoPlanAI):
        def create(self, **kw):
            if "bad.csv" in kw["messages"][-1]["content"]:
                raise ValueError("bad item")
            return super().create(**kw)

    def download(item, root, proxy):
        assert item.slug == "good"
        dest = root / "source.csv"
        dest.write_bytes(b"123")
        return AcquireArtifact(dataset_id=item.dataset_id, slug=item.slug, local_path=dest,
                               tool_used="httpx", branch_type="direct_download")

    with Session(engine) as session:
        summary = run_batch("plans", ids, db=session, storage=_FakeStorage(), ai_client=BadPlan(),
                            staging_dir=tmp_path / "staging", local_docs_dir=tmp_path / "docs",
                            checkpoint_db_path=tmp_path / "c.sqlite", direct_downloader=download)
        assert summary.failed_ids == ids[:1] and summary.succeeded_ids == ids[1:]
    engine.dispose()
