"""T3.2 确定性代码一键去重引擎与满 5 份批次触发判定测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块 + 核心高风险去重与事务一致性链路（+30%-50% → 目标 24+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest
from sqlalchemy.exc import OperationalError
from sqlmodel import Session, select

from pc_app.db import (
    BatchJob,
    Dataset,
    DatasetAlias,
    Paper,
    PaperDataset,
    SyncCursor,
    create_db_engine,
    init_db,
)
from pc_app.pipeline.dedup import filter_and_register_candidates, run_full_dedup_check
from shared.schemas import ExtractedDatasetItem, PaperDatasetExtractionResult


def _new_session() -> Session:
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    return Session(engine)


def _seed_paper(session: Session, paper_id: str = "W1") -> None:
    if session.get(SyncCursor, "src1") is None:
        session.add(SyncCursor(source_key="src1", source_name="ICLR", source_type="api"))
        session.flush()
    if session.get(Paper, paper_id) is None:
        session.add(
            Paper(
                paper_id=paper_id,
                source_key="src1",
                title=f"Paper {paper_id}",
                normalized_title=f"paper{paper_id.lower()}",
                venue="ICLR",
                year=2025,
            )
        )
        session.commit()


def _seed_etth1(session: Session, *, access_url: str = "https://github.com/zhouhaoyi/ETDataset/raw/main/ETTh1.csv") -> Dataset:
    ds = Dataset(
        slug="etth1",
        name="ETTh1",
        normalized_name="etth1",
        acquisition_type="direct_download",
        access_url=access_url,
        access_method="GitHub 直链下载",
        status="downloaded",
        mirror_path="/ts_dataset_mirror/datasets/etth1/ETTh1.csv",
    )
    session.add(ds)
    session.commit()
    session.refresh(ds)
    session.add(DatasetAlias(dataset_id=ds.dataset_id, alias_name="ETT-h1", normalized_alias="etth1"))
    session.add(DatasetAlias(dataset_id=ds.dataset_id, alias_name="Transformer-H1", normalized_alias="transformerh1"))
    session.commit()
    return ds


def _item(
    name: str,
    *,
    aliases: list[str] | None = None,
    acquisition_type: str = "direct_download",
    access_url: str = "https://example.org/data.csv",
    evidence: str = "We conduct experiments on this benchmark.",
) -> ExtractedDatasetItem:
    return ExtractedDatasetItem(
        name=name,
        aliases=aliases or [],
        acquisition_type=acquisition_type,  # type: ignore[arg-type]
        access_url=access_url if acquisition_type != "manual_or_unknown" else "",
        access_method="公开下载链接" if access_url else "仅提及名称",
        evidence=evidence,
    )


def _extraction(paper_id: str, items: list[ExtractedDatasetItem]) -> PaperDatasetExtractionResult:
    return PaperDatasetExtractionResult(
        paper_id=paper_id,
        paper_title=f"Paper {paper_id}",
        venue="ICLR",
        year=2025,
        has_dataset=bool(items),
        datasets=items,
    )


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：新增写库+刷新清单、跳过已有并补 N:M 溯源、全库一键复检 clean
# ---------------------------------------------------------------------------


def test_tc_t32_ep_001_registers_new_skips_existing_adds_provenance_and_renders_manifest(tmp_path: Path) -> None:
    """TC-T32-EP-001 [EP/正常输入] 命中别名的候选跳过建库但补 PAPER_DATASETS 溯源；新候选入队并刷新清单。"""
    with _new_session() as session:
        _seed_paper(session, "W1")
        existing = _seed_etth1(session)

        ext = _extraction(
            "W1",
            [
                _item("ett_h1", access_url=existing.access_url, evidence="Paper W1 cites ETT-h1."),
                _item("Weather", aliases=["Weather-21"], access_url="https://raw.githubusercontent.com/org/weather.csv"),
            ],
        )
        outcome = filter_and_register_candidates(ext, session, local_docs_dir=tmp_path)

        assert len(outcome.inserted_dataset_ids) == 1
        assert outcome.skipped_existing_names == ["ett_h1"]
        assert outcome.pending_total == 1
        assert outcome.should_trigger_batch is False
        assert outcome.next_batch_dataset_ids == []

        # 验证已存在数据集补录了 W1 的论文溯源关联
        links = session.exec(select(PaperDataset).where(PaperDataset.paper_id == "W1")).all()
        assert {lnk.dataset_id for lnk in links} == {existing.dataset_id, outcome.inserted_dataset_ids[0]}

        # 验证本地《数据集清单.md》同步写入了 Weather
        manifest_md = (tmp_path / "数据集清单.md").read_text(encoding="utf-8")
        assert "Weather" in manifest_md

        check = run_full_dedup_check(session)
        assert check.status == "clean"
        assert check.checked_datasets == 2


@pytest.mark.parametrize("variant_name", ["ETTh1", "ETT-h1", "ett_h1", "  etth1  ", "Transformer-H1", "transformer_h1"])
def test_tc_t32_ep_002_all_normalized_name_and_alias_variants_100pct_deduped(variant_name: str) -> None:
    """TC-T32-EP-002 [EP/信息矛盾] 6 种主名与别名变体均 100% 命中代码去重跳过不重复入库。"""
    with _new_session() as session:
        existing = _seed_etth1(session)
        ext = _extraction("W2", [_item(variant_name, access_url=existing.access_url)])
        outcome = filter_and_register_candidates(ext, session)
        assert outcome.inserted_dataset_ids == []
        assert outcome.skipped_existing_names == [variant_name]
        assert len(session.exec(select(Dataset)).all()) == 1


# ---------------------------------------------------------------------------
# 2. [边界值分析 BVA] 满 5 份批次触发精确边界：0 / 4 / 5 / 6 份 pending
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("pending_count", "expected_trigger", "expected_batch_len"),
    [
        (0, False, 0),
        (4, False, 0),
        (5, True, 5),
        (6, True, 5),
    ],
)
def test_tc_t32_bva_001_pending_count_batch_trigger_boundaries(
    pending_count: int,
    expected_trigger: bool,
    expected_batch_len: int,
) -> None:
    """TC-T32-BVA-001 [BVA/正常输入] 待下载数量 0/4/5/6 精确验证满 5 份触发边界与固定取前 5 个 ID。"""
    with _new_session() as session:
        items = [_item(f"TSBench{i}", access_url=f"https://data.org/b{i}.csv") for i in range(pending_count)]
        outcome = filter_and_register_candidates(_extraction("W_BVA", items), session, batch_threshold=5)
        assert outcome.pending_total == pending_count
        assert outcome.should_trigger_batch is expected_trigger
        assert len(outcome.next_batch_dataset_ids) == expected_batch_len
        if expected_trigger:
            assert outcome.next_batch_dataset_ids == sorted(outcome.next_batch_dataset_ids)


# ---------------------------------------------------------------------------
# 3. [信息缺失] EP：候选缺失 aliases/access_url，或 has_dataset=False 零数据论文
# ---------------------------------------------------------------------------


def test_tc_t32_ep_003_missing_aliases_and_url_registered_without_fabrication() -> None:
    """TC-T32-EP-003 [EP/信息缺失] 候选缺别名与链接时按主名登记 manual_or_unknown，绝不补造假链接。"""
    with _new_session() as session:
        ext = _extraction("W_MISS", [_item("PrivateGrid", aliases=[], acquisition_type="manual_or_unknown", access_url="")])
        outcome = filter_and_register_candidates(ext, session)
        assert len(outcome.inserted_dataset_ids) == 1
        saved = session.get(Dataset, outcome.inserted_dataset_ids[0])
        assert saved is not None
        assert saved.access_url == ""
        assert saved.acquisition_type == "manual_or_unknown"
        assert saved.domain == "待补全"


def test_tc_t32_ep_004_empty_extraction_is_noop() -> None:
    """TC-T32-EP-004 [EP/信息缺失] has_dataset=False 的空提取结果不写入任何记录且不报错。"""
    with _new_session() as session:
        outcome = filter_and_register_candidates(_extraction("W_EMPTY", []), session)
        assert outcome.inserted_dataset_ids == []
        assert outcome.pending_total == 0
        assert outcome.should_trigger_batch is False


# ---------------------------------------------------------------------------
# 4. [信息矛盾] DT 判定表：同别名不同 URL/分支冲突、已有运行/暂停锁定批次阻断触发、全库复检报冲突
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("cand_type", "cand_url", "expect_conflict"),
    [
        ("direct_download", "https://github.com/zhouhaoyi/ETDataset/raw/main/ETTh1.csv", False),
        ("direct_download", "https://huggingface.co/datasets/other/ETTh1-v2.csv", True),
        ("code_build", "https://github.com/another/build-etth1", True),
    ],
)
def test_tc_t32_dt_001_existing_dataset_url_or_branch_conflict_flagged_without_overwriting(
    cand_type: str,
    cand_url: str,
    expect_conflict: bool,
) -> None:
    """TC-T32-DT-001 [DT/信息矛盾] 命中主干但携带不同 URL 或分支时保留主干权威记录并返回冲突提示。"""
    with _new_session() as session:
        existing = _seed_etth1(session)
        orig_url = existing.access_url
        ext = _extraction("W_CONF", [_item("ett_h1", acquisition_type=cand_type, access_url=cand_url)])
        outcome = filter_and_register_candidates(ext, session)

        assert outcome.inserted_dataset_ids == []
        assert bool(outcome.conflicts) is expect_conflict
        session.refresh(existing)
        assert existing.access_url == orig_url  # 绝不静默覆盖权威主干


@pytest.mark.parametrize("active_status", ["planning", "running", "paused_cleanup"])
def test_tc_t32_dt_002_active_or_paused_batch_blocks_new_trigger_even_at_5_pending(active_status: str) -> None:
    """TC-T32-DT-002 [DT/信息矛盾] 存在运行中或暂停等清空批次时，即便满 5 份也不得重复触发新批次。"""
    with _new_session() as session:
        session.add(BatchJob(batch_id="b_lock", thread_id="th_lock", status=active_status))
        session.commit()

        items = [_item(f"Queue{i}", access_url=f"https://data.org/q{i}.csv") for i in range(5)]
        outcome = filter_and_register_candidates(_extraction("W_LOCK", items), session, batch_threshold=5)
        assert outcome.pending_total == 5
        assert outcome.should_trigger_batch is False
        assert outcome.next_batch_dataset_ids == []


def test_tc_t32_dt_003_full_dedup_check_detects_cross_dataset_normalized_collision() -> None:
    """TC-T32-DT-003 [DT/信息矛盾] 全库一键去重复检能捕获人为绕过写入的跨条目归一化冲突。"""
    with _new_session() as session:
        d1 = Dataset(slug="a1", name="PEMS-08", normalized_name="raw_a1", acquisition_type="direct_download", access_method="u")
        d2 = Dataset(slug="a2", name="pems_08", normalized_name="raw_a2", acquisition_type="direct_download", access_method="u")
        session.add_all([d1, d2])
        session.commit()

        report = run_full_dedup_check(session)
        assert report.status == "duplicates_found"
        assert len(report.duplicate_groups) == 1
        assert report.duplicate_groups[0]["normalized_key"] == "pems08"


# ---------------------------------------------------------------------------
# 5. [异常输出] EG 错误推测：同批自重复、空白别名、非法符号名混入合法候选
# ---------------------------------------------------------------------------


def test_tc_t32_eg_001_in_batch_duplicates_blank_aliases_and_symbol_only_names_cleaned() -> None:
    """TC-T32-EG-001 [EG/异常输出] 同批内重复变体（Solar/solar-data）、空白别名与纯符号名被前置清洗修正。"""
    with _new_session() as session:
        ext = _extraction(
            "W_DIRTY",
            [
                _item("---", acquisition_type="manual_or_unknown", access_url=""),  # 归一化后为空串
                _item("Solar", aliases=["  ", "---", "Solar-Energy", "solar_energy"], access_url="https://data.org/solar.csv"),
                _item("solar_energy", access_url="https://data.org/solar.csv"),  # 命中同批刚注册的别名
            ],
        )
        outcome = filter_and_register_candidates(ext, session)
        assert len(outcome.inserted_dataset_ids) == 1
        assert any(d.dedup_status == "skipped_invalid" for d in outcome.details)
        assert outcome.skipped_existing_names == ["solar_energy"]
        assert len(session.exec(select(Dataset)).all()) == 1


# ---------------------------------------------------------------------------
# 6. [服务超时] ST 状态转换：写库锁超时触发单事务原子回滚零半成品残留
# ---------------------------------------------------------------------------


def test_tc_t32_st_001_db_lock_timeout_rolls_back_atomically_with_zero_partial_rows(tmp_path: Path) -> None:
    """TC-T32-ST-001 [ST/服务超时] 模拟范围：本地临时 SQLite 双连接持有 EXCLUSIVE 写锁触发超时，不涉外网。"""
    db_file = tmp_path / "dedup_lock.db"
    engine = create_db_engine(f"sqlite:///{db_file}", busy_timeout_ms=100)
    init_db(engine)

    blocker = sqlite3.connect(str(db_file), isolation_level=None)
    try:
        blocker.execute("BEGIN EXCLUSIVE")
        with Session(engine) as session:
            ext = _extraction(
                "W_TO",
                [
                    _item("AtomicA", access_url="https://data.org/a.csv"),
                    _item("AtomicB", access_url="https://data.org/b.csv"),
                ],
            )
            with pytest.raises(OperationalError, match="locked"):
                filter_and_register_candidates(ext, session)
    finally:
        blocker.execute("ROLLBACK")
        blocker.close()

    # 锁释放后验证单事务原子回滚干净，数据库零半成品数据集与别名残留
    with Session(engine) as session:
        assert session.exec(select(Dataset)).all() == []
        assert session.exec(select(DatasetAlias)).all() == []
    engine.dispose()
