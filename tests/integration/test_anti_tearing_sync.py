"""T1.2 防撕裂跨端发布与安全删除顺序测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块 + 核心高风险链路（数据删除 & 跨端数据一致性加成 +30%-50% → 目标 28+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from sqlmodel import Session

from pc_app.db import BatchItem, BatchJob, Dataset, DatasetAlias, FailureLog, create_db_engine, init_db
from pc_app.pipeline.doc_sync import (
    DocSyncConsistencyError,
    DocSyncPublishError,
    delete_dataset_safely,
    publish_dataset,
    render_and_publish,
)
from shared.openlist_client import RemoteFileMeta, StorageError, StorageSizeConflictError


class FakeStorageAdapter:
    def __init__(
        self,
        *,
        size_override: int | None = None,
        bad_receipt_on: str | None = None,
        bad_receipt_value: Any = None,
        timeout_on: str | None = None,
        timeout_times: int = 99,
    ) -> None:
        self.calls: list[tuple[str, str]] = []
        self.uploaded_bytes: dict[str, bytes] = {}
        self.size_override = size_override
        self.bad_receipt_on = bad_receipt_on
        self.bad_receipt_value = bad_receipt_value if bad_receipt_value is not None else {"malformed": True}
        self.timeout_on = timeout_on
        self.timeout_times = timeout_times
        self._timeout_hits: dict[str, int] = {}

    def authenticate(self) -> str:
        return "fake-token"

    def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> Any:
        self.calls.append(("upload", remote_path))
        if self.timeout_on and self.timeout_on in remote_path:
            hits = self._timeout_hits.get(remote_path, 0)
            if hits < self.timeout_times:
                self._timeout_hits[remote_path] = hits + 1
                raise StorageError(f"OpenList 请求超时: {remote_path}")
        if self.bad_receipt_on and self.bad_receipt_on in remote_path:
            return self.bad_receipt_value

        data = local_path.read_bytes()
        actual_size = self.size_override if (self.size_override is not None and "/datasets/" in remote_path) else len(data)
        if verify_size and actual_size != len(data):
            raise StorageSizeConflictError(remote_path, expected_size=len(data), actual_size=actual_size)

        self.uploaded_bytes[remote_path] = data
        return RemoteFileMeta(name=Path(remote_path).name, path=remote_path, size=actual_size, is_dir=False)

    def get_meta(self, remote_path: str) -> RemoteFileMeta:
        self.calls.append(("get_meta", remote_path))
        data = self.uploaded_bytes[remote_path]
        return RemoteFileMeta(name=Path(remote_path).name, path=remote_path, size=len(data), is_dir=False)

    def list_dir(self, remote_dir: str) -> list[RemoteFileMeta]:
        self.calls.append(("list_dir", remote_dir))
        return []

    def download_to(self, remote_path: str, local_dest: Path) -> Path:
        self.calls.append(("download", remote_path))
        local_dest.write_bytes(self.uploaded_bytes[remote_path])
        return local_dest

    def remove_path(self, remote_dir: str, names: list[str]) -> None:
        self.calls.append(("remove", f"{remote_dir.rstrip('/')}/{','.join(names)}"))


def _seed_dataset(
    session: Session,
    *,
    slug: str = "etth1",
    name: str = "ETTh1",
    status: str = "downloaded",
    mirror_path: str = "/ts_dataset_mirror/datasets/etth1/ETTh1.csv",
    file_size: int = 12,
) -> Dataset:
    ds = Dataset(
        slug=slug,
        name=name,
        normalized_name=slug,
        acquisition_type="direct_download",
        access_url="https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETTh1.csv",
        access_method="GitHub 直链下载",
        status=status,
        mirror_path=mirror_path,
        downloaded_at=datetime(2026, 12, 30, 12, 0, 0),
        file_size=file_size,
        sha256="b" * 64 if status == "downloaded" else "",
        domain="能源与电力",
        summary="变压器油温基准数据集。",
    )
    session.add(ds)
    session.commit()
    session.refresh(ds)
    session.add(DatasetAlias(dataset_id=ds.dataset_id, alias_name=f"{name}-alias", normalized_alias=f"{slug}alias"))
    session.commit()
    return ds


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：防撕裂发布、安全删除、pending 删除跳过远端与自定义根路径
# ---------------------------------------------------------------------------


def test_tc_t12_ep_001_publish_and_delete_follow_strict_anti_tearing_order(tmp_path: Path) -> None:
    """TC-T12-EP-001 [EP/正常输入] 入库先传实体再覆写 4 文档；删除先删库→覆写 4 文档→最后删远端实体。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    local_file = tmp_path / "ETTh1.csv"
    local_file.write_bytes(b"123456789012")
    docs_dir = tmp_path / "docs"
    storage = FakeStorageAdapter()

    with Session(engine) as session:
        ds = _seed_dataset(session)
        assert ds.dataset_id is not None

        report = publish_dataset(session, storage, ds.dataset_id, local_file, docs_dir)
        assert report.pending_doc_sync is False
        assert len(report.uploaded_files) == 5

        upload_paths = [p for op, p in storage.calls if op == "upload"]
        assert upload_paths[0] == "/ts_dataset_mirror/datasets/etth1/ETTh1.csv"
        assert set(upload_paths[1:]) == {
            "/ts_dataset_mirror/catalog.json",
            "/ts_dataset_mirror/docs/数据集清单.md",
            "/ts_dataset_mirror/docs/数据下载文档.md",
            "/ts_dataset_mirror/docs/失败记录.md",
        }

        storage.calls.clear()
        delete_dataset_safely(session, storage, ds.dataset_id, docs_dir)
        assert session.get(Dataset, ds.dataset_id) is None

        catalog_idx = storage.calls.index(("upload", "/ts_dataset_mirror/catalog.json"))
        remove_idx = storage.calls.index(("remove", "/ts_dataset_mirror/datasets/etth1/ETTh1.csv"))
        assert catalog_idx < remove_idx
        cat_data = json.loads(storage.uploaded_bytes["/ts_dataset_mirror/catalog.json"].decode("utf-8"))
        assert cat_data["total_datasets"] == 0
    engine.dispose()


def test_tc_t12_ep_002_delete_pending_dataset_skips_remote_remove(tmp_path: Path) -> None:
    """TC-T12-EP-002 [EP/正常输入] 删除尚未上传实体的 pending 数据集时，只刷新清单不调用 remove_path。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    storage = FakeStorageAdapter()

    with Session(engine) as session:
        ds = _seed_dataset(session, slug="p1", name="Pending1", status="pending", mirror_path="", file_size=0)
        assert ds.dataset_id is not None

        delete_dataset_safely(session, storage, ds.dataset_id, tmp_path / "docs")
        assert session.get(Dataset, ds.dataset_id) is None
        assert not any(op == "remove" for op, _ in storage.calls)
        assert ("upload", "/ts_dataset_mirror/catalog.json") in storage.calls
    engine.dispose()


def test_tc_t12_ep_003_custom_remote_root_trailing_slash_normalized(tmp_path: Path) -> None:
    """TC-T12-EP-003 [EP/正常输入] 自定义 remote_root 带尾部斜杠时路径归一化无双斜杠。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    storage = FakeStorageAdapter()

    with Session(engine) as session:
        _seed_dataset(session, slug="w1", name="W1", status="pending", mirror_path="", file_size=0)
        report = render_and_publish(session, storage, tmp_path / "docs", remote_root="/custom_mirror/")
        assert "/custom_mirror/catalog.json" in report.uploaded_files
        assert all("//" not in p for p in report.uploaded_files)
    engine.dispose()


# ---------------------------------------------------------------------------
# 2. [边界值分析 BVA] 0B 实体发布、删 1 留 2、深层子目录远端路径
# ---------------------------------------------------------------------------


def test_tc_t12_bva_001_zero_byte_entity_and_nested_remote_path(tmp_path: Path) -> None:
    """TC-T12-BVA-001 [BVA/正常输入] 0 字节实体文件与深层嵌套网盘路径精准发布与删除。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    empty_file = tmp_path / "empty.zip"
    empty_file.write_bytes(b"")
    nested_remote = "/ts_dataset_mirror/datasets/sub/etth1/empty.zip"
    storage = FakeStorageAdapter()

    with Session(engine) as session:
        ds = _seed_dataset(session, mirror_path=nested_remote, file_size=0)
        assert ds.dataset_id is not None

        publish_dataset(session, storage, ds.dataset_id, empty_file, tmp_path / "docs")
        storage.calls.clear()
        delete_dataset_safely(session, storage, ds.dataset_id, tmp_path / "docs")
        assert ("remove", nested_remote) in storage.calls
    engine.dispose()


def test_tc_t12_bva_002_delete_one_of_three_preserves_remaining_datasets(tmp_path: Path) -> None:
    """TC-T12-BVA-002 [BVA/正常输入] 3 条数据中删除 1 条，其余 2 条在库与远端 catalog.json 中完好保留。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    storage = FakeStorageAdapter()

    with Session(engine) as session:
        d1 = _seed_dataset(session, slug="d1", name="D1", mirror_path="/ts_dataset_mirror/datasets/d1/d1.csv")
        _seed_dataset(session, slug="d2", name="D2", mirror_path="/ts_dataset_mirror/datasets/d2/d2.csv")
        _seed_dataset(session, slug="d3", name="D3", mirror_path="/ts_dataset_mirror/datasets/d3/d3.csv")
        assert d1.dataset_id is not None

        delete_dataset_safely(session, storage, d1.dataset_id, tmp_path / "docs")
        cat = json.loads(storage.uploaded_bytes["/ts_dataset_mirror/catalog.json"].decode("utf-8"))
        assert cat["total_datasets"] == 2
        assert {item["slug"] for item in cat["datasets"]} == {"d2", "d3"}
    engine.dispose()


# ---------------------------------------------------------------------------
# 3. [信息缺失] DT 判定表：缺实体文件 / 传目录 / 缺记录 / 缺 mirror_path
# ---------------------------------------------------------------------------


def test_tc_t12_dt_001_publish_missing_inputs_blocked_with_zero_remote_calls(tmp_path: Path) -> None:
    """TC-T12-DT-001 [DT/信息缺失] 实体不存在、传入目录、dataset_id 不存在、mirror_path 为空均零上传阻断。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    storage = FakeStorageAdapter()
    real_file = tmp_path / "ok.csv"
    real_file.write_bytes(b"abc")

    with Session(engine) as session:
        ds = _seed_dataset(session)
        assert ds.dataset_id is not None

        with pytest.raises(FileNotFoundError):
            publish_dataset(session, storage, ds.dataset_id, tmp_path / "nonexistent.csv", tmp_path / "docs")
        with pytest.raises(FileNotFoundError):
            publish_dataset(session, storage, ds.dataset_id, tmp_path, tmp_path / "docs")  # 目录非文件
        with pytest.raises(ValueError, match="不存在"):
            publish_dataset(session, storage, 99999, real_file, tmp_path / "docs")

        ds.mirror_path = "   "
        session.commit()
        with pytest.raises(ValueError, match="mirror_path"):
            publish_dataset(session, storage, ds.dataset_id, real_file, tmp_path / "docs")

        assert storage.calls == []
    engine.dispose()


# ---------------------------------------------------------------------------
# 4. [信息矛盾] DT/EG：远端大小冲突、二次重复删除、删清单失败阻断删远端实体
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_remote_size", [4, 999])
def test_tc_t12_dt_002_entity_size_mismatch_never_overwrites_catalog(tmp_path: Path, bad_remote_size: int) -> None:
    """TC-T12-DT-002 [DT/信息矛盾] 远端体积小于/大于本地 12B 均抛冲突，绝不覆盖网盘清单。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    local_file = tmp_path / "ETTh1.csv"
    local_file.write_bytes(b"123456789012")
    storage = FakeStorageAdapter(size_override=bad_remote_size)

    with Session(engine) as session:
        ds = _seed_dataset(session)
        assert ds.dataset_id is not None
        with pytest.raises(StorageSizeConflictError):
            publish_dataset(session, storage, ds.dataset_id, local_file, tmp_path / "docs")
        assert ("upload", "/ts_dataset_mirror/catalog.json") not in storage.calls
    engine.dispose()


def test_tc_t12_eg_001_double_delete_and_delete_doc_failure_never_calls_remove(tmp_path: Path) -> None:
    """TC-T12-EG-001 [EG/信息矛盾] 二次删除报不存在且零远端动作；删清单失败时绝不执行步骤③删远端实体。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    storage = FakeStorageAdapter()

    with Session(engine) as session:
        ds1 = _seed_dataset(session, slug="d1", name="D1", mirror_path="/ts_dataset_mirror/datasets/d1/d1.csv")
        ds2 = _seed_dataset(session, slug="d2", name="D2", mirror_path="/ts_dataset_mirror/datasets/d2/d2.csv")
        assert ds1.dataset_id is not None and ds2.dataset_id is not None

        delete_dataset_safely(session, storage, ds1.dataset_id, tmp_path / "docs")
        storage.calls.clear()
        with pytest.raises(ValueError, match="不存在"):
            delete_dataset_safely(session, storage, ds1.dataset_id, tmp_path / "docs")
        assert storage.calls == []

        # 步骤②清单上传失败时，绝不越过清单去删除远端实体
        failing_storage = FakeStorageAdapter(timeout_on="catalog.json")
        with pytest.raises(StorageError, match="超时"):
            delete_dataset_safely(session, failing_storage, ds2.dataset_id, tmp_path / "docs")
        assert not any(op == "remove" for op, _ in failing_storage.calls)
    engine.dispose()


# ---------------------------------------------------------------------------
# 5. [异常输出] EG 错误推测：畸形回执（非对象 / 空路径 / 错大小）在实体与文档两阶段拦截
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("target_match", "bad_receipt", "expected_exc"),
    [
        ("/datasets/etth1/", {"malformed": True}, DocSyncPublishError),
        ("/datasets/etth1/", RemoteFileMeta(name="x", path="", size=12, is_dir=False), DocSyncPublishError),
        ("/datasets/etth1/", RemoteFileMeta(name="x", path="/p", size=999, is_dir=False), StorageSizeConflictError),
        ("catalog.json", {"malformed": True}, DocSyncPublishError),
        ("数据集清单.md", RemoteFileMeta(name="m", path="", size=10, is_dir=False), DocSyncPublishError),
    ],
)
def test_tc_t12_eg_002_malformed_storage_receipts_intercepted_everywhere(
    tmp_path: Path,
    target_match: str,
    bad_receipt: Any,
    expected_exc: type[Exception],
) -> None:
    """TC-T12-EG-002 [EG/异常输出] 实体或文档上传返回畸形/空路径/错大小回执均被拦截。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    local_file = tmp_path / "ETTh1.csv"
    local_file.write_bytes(b"123456789012")
    storage = FakeStorageAdapter(bad_receipt_on=target_match, bad_receipt_value=bad_receipt)

    with Session(engine) as session:
        ds = _seed_dataset(session)
        assert ds.dataset_id is not None
        with pytest.raises(expected_exc):
            publish_dataset(session, storage, ds.dataset_id, local_file, tmp_path / "docs")
        if "/datasets/" in target_match:
            assert ("upload", "/ts_dataset_mirror/catalog.json") not in storage.calls
    engine.dispose()


# ---------------------------------------------------------------------------
# 6. [服务超时 & 状态转换 ST] 逐文档超时补偿与发布→删除→重建闭环
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("doc_target", ["catalog.json", "数据集清单.md", "数据下载文档.md", "失败记录.md"])
def test_tc_t12_st_001_step3_timeout_on_any_doc_sets_compensation_and_recovers(
    tmp_path: Path,
    doc_target: str,
) -> None:
    """TC-T12-ST-001 [ST/服务超时] 模拟范围：FakeStorageAdapter 按文档名注入超时，不涉真实 OpenList/网盘。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    local_file = tmp_path / "ETTh1.csv"
    local_file.write_bytes(b"123456789012")
    storage = FakeStorageAdapter(timeout_on=doc_target)

    with Session(engine) as session:
        ds = _seed_dataset(session)
        assert ds.dataset_id is not None
        with pytest.raises(DocSyncPublishError) as exc_info:
            publish_dataset(session, storage, ds.dataset_id, local_file, tmp_path / "docs")
        assert exc_info.value.pending_doc_sync is True

        storage.timeout_on = None
        recovered = render_and_publish(session, storage, tmp_path / "docs")
        assert "/ts_dataset_mirror/catalog.json" in recovered.uploaded_files
    engine.dispose()


def test_tc_t12_st_002_step1_timeout_and_publish_delete_republish_cycle(tmp_path: Path) -> None:
    """TC-T12-ST-002 [ST/服务超时] 模拟范围：FakeStorageAdapter 模拟步骤①超时（绝不写清单）及发布-删除-重发布闭环。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    local_file = tmp_path / "ETTh1.csv"
    local_file.write_bytes(b"123456789012")

    with Session(engine) as session:
        ds = _seed_dataset(session)
        assert ds.dataset_id is not None

        # 步骤①超时：绝不覆盖 catalog.json
        timeout_storage = FakeStorageAdapter(timeout_on="/datasets/etth1/")
        with pytest.raises(StorageError, match="超时"):
            publish_dataset(session, timeout_storage, ds.dataset_id, local_file, tmp_path / "docs_t")
        assert ("upload", "/ts_dataset_mirror/catalog.json") not in timeout_storage.calls

        # 发布 → 删除 → 重建同名 Slug 再发布
        ok_storage = FakeStorageAdapter()
        publish_dataset(session, ok_storage, ds.dataset_id, local_file, tmp_path / "docs_ok")
        delete_dataset_safely(session, ok_storage, ds.dataset_id, tmp_path / "docs_ok")

        ds_reborn = _seed_dataset(session)
        assert ds_reborn.dataset_id is not None
        report = publish_dataset(session, ok_storage, ds_reborn.dataset_id, local_file, tmp_path / "docs_ok")
        assert report.pending_doc_sync is False
        cat = json.loads(ok_storage.uploaded_bytes["/ts_dataset_mirror/catalog.json"].decode("utf-8"))
        assert cat["total_datasets"] == 1 and cat["datasets"][0]["slug"] == "etth1"
    engine.dispose()


def test_tc_t12_eg_003_dirty_db_state_blocks_render_and_publish_with_zero_uploads(tmp_path: Path) -> None:
    """TC-T12-EG-003 [EG/信息矛盾] 数据库存在状态矛盾时 render_and_publish 直接阻断，绝不向网盘推脏清单。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    storage = FakeStorageAdapter()

    with Session(engine) as session:
        session.add(
            Dataset(
                slug="dirty",
                name="Dirty",
                normalized_name="dirty",
                acquisition_type="direct_download",
                access_method="u",
                status="failed",  # 缺少 FAILURE_LOGS
            )
        )
        session.commit()
        with pytest.raises(DocSyncConsistencyError):
            render_and_publish(session, storage, tmp_path / "docs")
        assert storage.calls == []
    engine.dispose()


def test_tc_t12_st_003_delete_syncs_all_4_remote_docs_and_handles_step3_remove_failure(tmp_path: Path) -> None:
    """TC-T12-ST-003 [ST/服务超时] 模拟范围：FakeStorageAdapter 模拟步骤③ remove_path 失败，验证网盘 4 文档已先清死链。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)

    class _RemoveFailsStorage(FakeStorageAdapter):
        def remove_path(self, remote_dir: str, names: list[str]) -> None:
            super().remove_path(remote_dir, names)
            raise StorageError("remote remove timeout")

    storage = _RemoveFailsStorage()
    with Session(engine) as session:
        ds = _seed_dataset(session, slug="del_t", name="DelTarget", mirror_path="/ts_dataset_mirror/datasets/del_t/a.csv")
        assert ds.dataset_id is not None
        session.add(BatchJob(batch_id="b_del", thread_id="t_del"))
        session.commit()
        item = BatchItem(batch_id="b_del", dataset_id=ds.dataset_id, branch_type="direct_download", retry_count=3)
        session.add(item)
        session.commit()
        session.refresh(item)
        session.add(FailureLog(dataset_id=ds.dataset_id, item_id=item.item_id, dataset_name="DelTarget", error_reason="old err", resolved=True))
        session.commit()

        with pytest.raises(StorageError, match="remove timeout"):
            delete_dataset_safely(session, storage, ds.dataset_id, tmp_path / "docs")

        # 防撕裂核心保障：即使步骤③删实体超时，网盘 4 份权威文档已先移除该条目，绝不让实验室拿到死链
        for doc_key in (
            "/ts_dataset_mirror/catalog.json",
            "/ts_dataset_mirror/docs/数据集清单.md",
            "/ts_dataset_mirror/docs/数据下载文档.md",
            "/ts_dataset_mirror/docs/失败记录.md",
        ):
            assert b"DelTarget" not in storage.uploaded_bytes[doc_key]
    engine.dispose()


@pytest.mark.parametrize(
    ("acquisition_type", "filename"),
    [("direct_download", "ETTh1.csv"), ("code_build", "PEMS08_built.zip")],
)
def test_tc_t12_ep_004_publish_supports_both_acquisition_branches(
    tmp_path: Path,
    acquisition_type: str,
    filename: str,
) -> None:
    """TC-T12-EP-004 [EP/正常输入] 直接下载与代码构建双分支产物均遵循先实体后清单发布。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    local_file = tmp_path / filename
    local_file.write_bytes(b"payload-bytes")
    remote_path = f"/ts_dataset_mirror/datasets/b1/{filename}"
    storage = FakeStorageAdapter()

    with Session(engine) as session:
        ds = Dataset(
            slug="b1",
            name="BranchDS",
            normalized_name="branchds",
            acquisition_type=acquisition_type,
            access_method="双分支测试",
            status="downloaded",
            mirror_path=remote_path,
            file_size=len(b"payload-bytes"),
            sha256="d" * 64,
        )
        session.add(ds)
        session.commit()
        session.refresh(ds)
        assert ds.dataset_id is not None

        report = publish_dataset(session, storage, ds.dataset_id, local_file, tmp_path / "docs")
        assert report.uploaded_files[0] == remote_path
        assert report.pending_doc_sync is False
    engine.dispose()
