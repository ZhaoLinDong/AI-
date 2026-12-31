"""T0.3 9 张 3NF 核心表建模与数据一致性测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（10-30 条）+ 核心数据一致性/级联删除高风险链路加成（+30%-50% → 目标 40+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest
from sqlalchemy import inspect, text
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlmodel import Session, select

from pc_app.db import (
    BatchItem,
    BatchJob,
    Dataset,
    DatasetAlias,
    FailureLog,
    Paper,
    PaperDataset,
    SyncCursor,
    SystemSetting,
    create_db_engine,
    init_db,
)

# 与 architecture.md v1.7 逐字段可空规范 100% 对齐
TABLE_NULLABILITY_SPEC: dict[str, dict[str, bool]] = {
    "sync_cursors": {
        "source_key": False, "source_name": False, "source_type": False,
        "last_cursor": True, "last_run_at": False, "enabled": False,
    },
    "papers": {
        "paper_id": False, "source_key": False, "title": False, "normalized_title": False,
        "venue": False, "year": False, "doi": True, "pdf_url": False,
        "repo_url": False, "status": False, "created_at": False,
    },
    "paper_datasets": {
        "id": False, "paper_id": False, "dataset_id": False,
        "evidence": False, "discovered_at": False,
    },
    "datasets": {
        "dataset_id": False, "slug": False, "name": False, "normalized_name": False,
        "acquisition_type": False, "access_url": False, "access_method": False, "status": False,
        "mirror_path": False, "downloaded_at": False, "file_size": False, "sha256": False,
        "domain": False, "summary": False, "updated_at": False,
    },
    "dataset_aliases": {
        "alias_id": False, "dataset_id": False, "alias_name": False, "normalized_alias": False,
    },
    "batch_jobs": {
        "batch_id": False, "thread_id": False, "target_size": False,
        "max_batch_bytes": False, "staged_bytes": False, "status": False,
        "staging_cleared": False, "created_at": False, "finished_at": True,
    },
    "batch_items": {
        "item_id": False, "batch_id": False, "dataset_id": False, "branch_type": False,
        "checkpoint_ok": False, "retry_count": False, "executed_at": True, "staged_artifact": True,
    },
    "failure_logs": {
        "log_id": False, "dataset_id": False, "item_id": False, "dataset_name": False,
        "retry_count": False, "error_reason": False, "resolved": False, "failed_at": False,
    },
    "system_settings": {
        "config_key": False, "config_value": False, "description": True, "updated_at": False,
    },
}


def _mem_engine():
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    return engine


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：9 表完整 DDL、WAL 模式、全表写入与 ORM 关联导航
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("table_name", sorted(TABLE_NULLABILITY_SPEC.keys()))
def test_tc_t03_ep_001_every_table_columns_and_nullability_match_spec(table_name: str) -> None:
    """TC-T03-EP-001 [EP/正常输入] 逐表验证全部 9 张表的列名、列数及每列 NOT NULL/NULL 约束。"""
    engine = _mem_engine()
    cols = {c["name"]: c["nullable"] for c in inspect(engine).get_columns(table_name)}
    assert cols == TABLE_NULLABILITY_SPEC[table_name]
    engine.dispose()


def test_tc_t03_ep_002_file_db_enables_wal_and_fk_and_full_9table_roundtrip(tmp_path: Path) -> None:
    """TC-T03-EP-002 [EP/正常输入] 文件型 SQLite 启用 WAL 与 FK，9 张表写入及关联关系回读完整。"""
    db_file = tmp_path / "mirror.db"
    engine = create_db_engine(f"sqlite:///{db_file}")
    init_db(engine)

    with engine.connect() as conn:
        assert conn.execute(text("PRAGMA journal_mode")).scalar() == "wal"
        assert conn.execute(text("PRAGMA foreign_keys")).scalar() == 1

    with Session(engine) as session:
        cursor = SyncCursor(source_key="openalex_iclr", source_name="ICLR", source_type="api")
        paper = Paper(
            paper_id="W1",
            source_key="openalex_iclr",
            title="Informer",
            normalized_title="informer",
            venue="AAAI",
            year=2021,
            pdf_url="https://arxiv.org/pdf/2012.07436.pdf",
            repo_url="https://github.com/zhouhaoyi/ETDataset",
        )
        ds = Dataset(
            slug="etth1",
            name="ETTh1",
            normalized_name="etth1",
            acquisition_type="direct_download",
            access_url="https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETT-small/ETTh1.csv",
            access_method="GitHub 直链下载",
        )
        session.add_all([cursor, paper, ds])
        session.commit()
        session.refresh(ds)

        alias = DatasetAlias(dataset_id=ds.dataset_id, alias_name="ETT-h1", normalized_alias="etth1")
        link = PaperDataset(paper_id="W1", dataset_id=ds.dataset_id, evidence="We evaluate on ETTh1.")
        job = BatchJob(batch_id="batch_1", thread_id="thread_1")
        item = BatchItem(batch_id="batch_1", dataset_id=ds.dataset_id, branch_type="direct_download")
        setting = SystemSetting(config_key="vpn_proxy_port", config_value="7890")
        session.add_all([alias, link, job, item, setting])
        session.commit()
        session.refresh(item)

        log = FailureLog(
            dataset_id=ds.dataset_id,
            item_id=item.item_id,
            dataset_name="ETTh1",
            error_reason="timeout after 3 retries",
        )
        session.add(log)
        session.commit()

        loaded = session.exec(select(Dataset).where(Dataset.slug == "etth1")).one()
        assert loaded.domain == "待补全"
        assert loaded.file_size == 0
        assert loaded.status == "pending"
        assert len(loaded.aliases) == 1
        assert len(loaded.paper_links) == 1
        assert len(loaded.batch_items) == 1
        assert len(loaded.failure_logs) == 1

    engine.dispose()


def test_tc_t03_ep_003_multiple_null_dois_allowed_for_cn_papers() -> None:
    """TC-T03-EP-003 [EP/信息缺失] 多篇无 DOI 中文文献允许同时写入 doi=NULL 而不误报唯一冲突。"""
    engine = _mem_engine()
    with Session(engine) as session:
        session.add(SyncCursor(source_key="cn_cjc", source_name="计算机学报", source_type="web_cn"))
        session.add(Paper(paper_id="CN1", source_key="cn_cjc", title="中文1", normalized_title="中文1", venue="计算机学报", year=2024, doi=None))
        session.add(Paper(paper_id="CN2", source_key="cn_cjc", title="中文2", normalized_title="中文2", venue="计算机学报", year=2025, doi=None))
        session.commit()
        assert len(session.exec(select(Paper)).all()) == 2
    engine.dispose()


# ---------------------------------------------------------------------------
# 2. [边界值分析 BVA] 年份、64位大文件体积、SHA256 边界
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("year", "should_pass"), [(1899, False), (1900, True), (2100, True), (2101, False)])
def test_tc_t03_bva_001_papers_year_check_boundaries(year: int, should_pass: bool) -> None:
    """TC-T03-BVA-001 [BVA/异常输出] PAPERS.year 数据库 CHECK 边界 1899/1900/2100/2101 验证。"""
    engine = _mem_engine()
    with Session(engine) as session:
        session.add(SyncCursor(source_key="s1", source_name="S1", source_type="api"))
        session.add(Paper(paper_id="P1", source_key="s1", title="T", normalized_title="t", venue="ICLR", year=year))
        if should_pass:
            session.commit()
            assert session.get(Paper, "P1").year == year
        else:
            with pytest.raises(IntegrityError):
                session.commit()
            session.rollback()
    engine.dispose()


@pytest.mark.parametrize("file_size", [0, 1, 10_737_418_240])
def test_tc_t03_bva_002_datasets_bigint_file_size_over_4gb(file_size: int) -> None:
    """TC-T03-BVA-002 [BVA/正常输入] DATASETS.file_size 支持 0B 至 >10GB 64 位整数无溢出。"""
    engine = _mem_engine()
    with Session(engine) as session:
        ds = Dataset(
            slug="big",
            name="BigTS",
            normalized_name="bigts",
            acquisition_type="direct_download",
            access_method="直链",
            file_size=file_size,
            sha256="f" * 64,
        )
        session.add(ds)
        session.commit()
        session.refresh(ds)
        assert ds.file_size == file_size
        assert len(ds.sha256) == 64
    engine.dispose()


# ---------------------------------------------------------------------------
# 3. [信息缺失] EG：核心表强非空字段逐列硬拦截
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql_stmt",
    [
        "INSERT INTO datasets (slug, name, normalized_name, acquisition_type, access_method) VALUES (NULL, 'E', 'e', 'direct_download', 'u')",
        "INSERT INTO datasets (slug, name, normalized_name, acquisition_type, access_method) VALUES ('e', NULL, 'e', 'direct_download', 'u')",
        "INSERT INTO datasets (slug, name, normalized_name, acquisition_type, access_method) VALUES ('e', 'E', 'e', 'direct_download', NULL)",
        "INSERT INTO datasets (slug, name, normalized_name, acquisition_type, access_method, mirror_path) VALUES ('e', 'E', 'e', 'direct_download', 'u', NULL)",
        "INSERT INTO datasets (slug, name, normalized_name, acquisition_type, access_method, domain) VALUES ('e', 'E', 'e', 'direct_download', 'u', NULL)",
        "INSERT INTO failure_logs (dataset_id, item_id, dataset_name, error_reason) VALUES (1, NULL, 'E', 'err')",
        "INSERT INTO failure_logs (dataset_id, item_id, dataset_name, error_reason) VALUES (1, 1, 'E', NULL)",
    ],
)
def test_tc_t03_eg_001_not_null_columns_strictly_rejected(sql_stmt: str) -> None:
    """TC-T03-EG-001 [EG/信息缺失] DATASETS 与 FAILURE_LOGS 关键强非空列传入 NULL 均被数据库硬拦截。"""
    engine = _mem_engine()
    with engine.begin() as conn:
        with pytest.raises(IntegrityError):
            conn.execute(text(sql_stmt))
    engine.dispose()


# ---------------------------------------------------------------------------
# 4. [信息矛盾] DT/EG：全量唯一键冲突、孤儿外键冲突与级联/限制删除规则
# ---------------------------------------------------------------------------


def test_tc_t03_eg_002_all_unique_constraints_enforce_conflict() -> None:
    """TC-T03-EG-002 [EG/信息矛盾] 逐项验证 slug/normalized_name/normalized_alias/thread_id/联合唯一键冲突。"""
    engine = _mem_engine()
    with Session(engine) as session:
        session.add(SyncCursor(source_key="s1", source_name="S1", source_type="api"))
        session.add(Paper(paper_id="P1", source_key="s1", title="T1", normalized_title="t1", venue="ICLR", year=2024, doi="10.1/a"))
        ds = Dataset(slug="etth1", name="ETTh1", normalized_name="etth1", acquisition_type="direct_download", access_method="u")
        session.add(ds)
        session.add(BatchJob(batch_id="b1", thread_id="th1"))
        session.commit()
        session.refresh(ds)

        session.add(DatasetAlias(dataset_id=ds.dataset_id, alias_name="ETT-h1", normalized_alias="etth1"))
        session.add(PaperDataset(paper_id="P1", dataset_id=ds.dataset_id, evidence="ev"))
        session.commit()

        conflict_objects = [
            Dataset(slug="etth1", name="DupSlug", normalized_name="dupslug", acquisition_type="direct_download", access_method="u"),
            Dataset(slug="dup_norm", name="ETTh1", normalized_name="etth1", acquisition_type="direct_download", access_method="u"),
            DatasetAlias(dataset_id=ds.dataset_id, alias_name="ett_h1", normalized_alias="etth1"),
            PaperDataset(paper_id="P1", dataset_id=ds.dataset_id, evidence="dup link"),
            BatchJob(batch_id="b2", thread_id="th1"),
            Paper(paper_id="P2", source_key="s1", title="T1 dup", normalized_title="t1", venue="ICLR", year=2024),
            Paper(paper_id="P3", source_key="s1", title="T3", normalized_title="t3", venue="ICLR", year=2024, doi="10.1/a"),
        ]
        for obj in conflict_objects:
            session.add(obj)
            with pytest.raises(IntegrityError):
                session.commit()
            session.rollback()
    engine.dispose()


def test_tc_t03_eg_003_orphan_fk_blocked_and_cascade_vs_restrict_delete() -> None:
    """TC-T03-EG-003 [EG/信息矛盾] 孤儿外键阻断；删 Dataset 级联清 4 子表；删被引用 SyncCursor 被 RESTRICT 阻断。"""
    engine = _mem_engine()
    with Session(engine) as session:
        src = SyncCursor(source_key="s1", source_name="S1", source_type="api")
        paper = Paper(paper_id="P1", source_key="s1", title="T1", normalized_title="t1", venue="ICLR", year=2024)
        ds = Dataset(slug="etth1", name="ETTh1", normalized_name="etth1", acquisition_type="direct_download", access_method="u")
        job = BatchJob(batch_id="b1", thread_id="th1")
        session.add_all([src, paper, ds, job])
        session.commit()
        session.refresh(ds)

        item = BatchItem(batch_id="b1", dataset_id=ds.dataset_id, branch_type="direct_download")
        session.add_all([
            DatasetAlias(dataset_id=ds.dataset_id, alias_name="ETT-h1", normalized_alias="etth1"),
            PaperDataset(paper_id="P1", dataset_id=ds.dataset_id, evidence="ev"),
            item,
        ])
        session.commit()
        session.refresh(item)
        session.add(FailureLog(dataset_id=ds.dataset_id, item_id=item.item_id, dataset_name="ETTh1", error_reason="err"))
        session.commit()

        # 孤儿外键阻断
        session.add(DatasetAlias(dataset_id=99999, alias_name="Ghost", normalized_alias="ghost"))
        with pytest.raises(IntegrityError):
            session.commit()
        session.rollback()

        # ON DELETE RESTRICT：存在关联论文时禁止删除 SyncCursor
        session.delete(session.get(SyncCursor, "s1"))
        with pytest.raises(IntegrityError):
            session.commit()
        session.rollback()

        # ON DELETE CASCADE：删除 Dataset 自动级联清理全部 4 张子表
        session.delete(session.get(Dataset, ds.dataset_id))
        session.commit()
        assert session.exec(select(DatasetAlias)).all() == []
        assert session.exec(select(PaperDataset)).all() == []
        assert session.exec(select(BatchItem)).all() == []
        assert session.exec(select(FailureLog)).all() == []

    engine.dispose()


# ---------------------------------------------------------------------------
# 5. [异常输出] DT 判定表：全部 5 处状态/枚举 CHECK 约束
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_sql",
    [
        "INSERT INTO datasets (slug, name, normalized_name, acquisition_type, access_method, status) VALUES ('b1','B','b1','direct_download','u','corrupted')",
        "INSERT INTO datasets (slug, name, normalized_name, acquisition_type, access_method) VALUES ('b2','B','b2','ftp_invalid','u')",
        "INSERT INTO batch_jobs (batch_id, thread_id, status) VALUES ('j1','t1','unknown_state')",
    ],
)
def test_tc_t03_dt_001_invalid_enum_values_rejected_by_check_constraints(bad_sql: str) -> None:
    """TC-T03-DT-001 [DT/异常输出] 非法状态/获取类型枚举值被数据库 CHECK 约束拦截。"""
    engine = _mem_engine()
    with engine.begin() as conn:
        with pytest.raises(IntegrityError):
            conn.execute(text(bad_sql))
    engine.dispose()


# ---------------------------------------------------------------------------
# 6. [状态转换 ST & 服务超时] 生命周期状态迁移 + 写锁竞争回滚
# ---------------------------------------------------------------------------


def test_tc_t03_st_001_dataset_and_batch_lifecycle_transitions() -> None:
    """TC-T03-ST-001 [ST/正常输入] 验证 Dataset 与 BatchJob 合法状态机全路径持久化迁移。"""
    engine = _mem_engine()
    with Session(engine) as session:
        ds = Dataset(slug="w", name="Weather", normalized_name="weather", acquisition_type="direct_download", access_method="u")
        job = BatchJob(batch_id="b1", thread_id="th1")
        session.add_all([ds, job])
        session.commit()

        for next_ds_status in ("running", "failed", "pending", "running", "downloaded"):
            ds.status = next_ds_status
            session.commit()
            session.refresh(ds)
            assert ds.status == next_ds_status

        for next_job_status in ("running", "paused_cleanup", "completed"):
            job.status = next_job_status
            session.commit()
            session.refresh(job)
            assert job.status == next_job_status
    engine.dispose()


def test_tc_t03_st_002_sqlite_write_lock_timeout_rollback_and_recovery(tmp_path: Path) -> None:
    """TC-T03-ST-002 [ST/服务超时] 模拟范围：本地临时 SQLite 文件用独立连接持有 EXCLUSIVE 写锁，不涉外网。"""
    db_file = tmp_path / "locked.db"
    engine = create_db_engine(f"sqlite:///{db_file}", busy_timeout_ms=100)
    init_db(engine)

    blocker = sqlite3.connect(str(db_file), isolation_level=None)
    try:
        blocker.execute("BEGIN EXCLUSIVE")
        with Session(engine) as session:
            session.add(SystemSetting(config_key="k1", config_value="v1"))
            with pytest.raises(OperationalError, match="locked"):
                session.commit()
            session.rollback()
    finally:
        blocker.execute("ROLLBACK")
        blocker.close()

    with Session(engine) as session:
        assert session.get(SystemSetting, "k1") is None
        session.add(SystemSetting(config_key="k1", config_value="v1"))
        session.commit()
        assert session.get(SystemSetting, "k1").config_value == "v1"

    engine.dispose()
