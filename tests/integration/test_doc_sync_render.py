"""T1.1 SQLite 单源确定性渲染引擎测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（10-30 条）+ 核心数据一致性高风险链路加成（+30%-50% → 目标 28+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path

import pytest
from sqlmodel import Session

from pc_app.db import (
    BatchItem,
    BatchJob,
    Dataset,
    DatasetAlias,
    FailureLog,
    Paper,
    PaperDataset,
    SyncCursor,
    create_db_engine,
    init_db,
)
from pc_app.pipeline.doc_sync import DocSyncConsistencyError, render_local_docs
from shared.schemas import CatalogJson


def _new_session() -> Session:
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    return Session(engine)


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：空库、混合四态 + N:M 论文多对多引用、已修复失败日志
# ---------------------------------------------------------------------------


def test_tc_t11_ep_001_empty_database_renders_valid_empty_docs_and_catalog(tmp_path: Path) -> None:
    """TC-T11-EP-001 [EP/信息缺失] 空数据库渲染 4 份合法文档，零数据且不编造假条目。"""
    with _new_session() as session:
        res = render_local_docs(session, tmp_path)
        assert "暂无数据集记录" in res.manifest_path.read_text(encoding="utf-8")
        assert "暂无已下载数据集" in res.downloads_path.read_text(encoding="utf-8")
        assert "暂无失败记录" in res.failures_path.read_text(encoding="utf-8")
        cat = CatalogJson.model_validate_json(res.catalog_path.read_text(encoding="utf-8"))
        assert cat.total_datasets == 0
        assert cat.downloaded_count == 0
        assert cat.datasets == []


def test_tc_t11_ep_002_mixed_4_states_nm_papers_and_aliases_render(tmp_path: Path) -> None:
    """TC-T11-EP-002 [EP/正常输入] 覆盖 pending/running/downloaded/failed 四态 + 多别名 + N:M 论文溯源。"""
    with _new_session() as session:
        session.add(SyncCursor(source_key="openalex_top", source_name="TopVenues", source_type="api"))
        session.add_all([
            Paper(paper_id="W1", source_key="openalex_top", title="Informer", normalized_title="informer", venue="AAAI", year=2021),
            Paper(paper_id="W2", source_key="openalex_top", title="Autoformer", normalized_title="autoformer", venue="NeurIPS", year=2021),
        ])
        ds_p = Dataset(slug="weather", name="Weather", normalized_name="weather", acquisition_type="direct_download", access_method="直链", status="pending")
        ds_r = Dataset(slug="traffic", name="Traffic", normalized_name="traffic", acquisition_type="direct_download", access_method="直链", status="running")
        ds_d = Dataset(
            slug="etth1", name="ETTh1", normalized_name="etth1", acquisition_type="direct_download",
            access_url="https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETTh1.csv",
            access_method="GitHub 直链下载", status="downloaded",
            mirror_path="/ts_dataset_mirror/datasets/etth1/ETTh1.csv",
            downloaded_at=datetime(2026, 12, 30, 10, 25, 18),
            file_size=2589657, sha256="a" * 64, domain="能源与电力",
            summary="变压器每小时油温与六项电力负荷指标，长期时序预测经典基准数据集。",
        )
        ds_f = Dataset(slug="pems08", name="PEMS08", normalized_name="pems08", acquisition_type="code_build", access_method="构建脚本", status="failed")
        session.add_all([ds_p, ds_r, ds_d, ds_f])
        session.commit()
        for ds in (ds_d, ds_f):
            session.refresh(ds)

        session.add_all([
            DatasetAlias(dataset_id=ds_d.dataset_id, alias_name="ETT-h1", normalized_alias="etth1"),
            DatasetAlias(dataset_id=ds_d.dataset_id, alias_name="Electricity Transformer H1", normalized_alias="electricitytransformerh1"),
            PaperDataset(paper_id="W1", dataset_id=ds_d.dataset_id, evidence="Informer uses ETTh1."),
            PaperDataset(paper_id="W2", dataset_id=ds_d.dataset_id, evidence="Autoformer uses ETTh1."),
            BatchJob(batch_id="b1", thread_id="t1"),
        ])
        session.commit()
        item = BatchItem(batch_id="b1", dataset_id=ds_f.dataset_id, branch_type="code_build", retry_count=3)
        session.add(item)
        session.commit()
        session.refresh(item)
        session.add(FailureLog(dataset_id=ds_f.dataset_id, item_id=item.item_id, dataset_name="PEMS08", error_reason="git timeout"))
        session.commit()

        res = render_local_docs(session, tmp_path)
        manifest_md = res.manifest_path.read_text(encoding="utf-8")
        downloads_md = res.downloads_path.read_text(encoding="utf-8")
        failures_md = res.failures_path.read_text(encoding="utf-8")

        for token in ("Weather", "Traffic", "ETTh1", "PEMS08", "pending", "running", "downloaded", "failed", "2589657", "能源与电力"):
            assert token in manifest_md
        assert "ETTh1" in downloads_md
        for excluded in ("Weather", "Traffic", "PEMS08"):
            assert excluded not in downloads_md
        assert "PEMS08" in failures_md and "未修复" in failures_md

        cat = CatalogJson.model_validate(json.loads(res.catalog_path.read_text(encoding="utf-8")))
        assert cat.total_datasets == 4 and cat.downloaded_count == 1
        etth1_dto = next(d for d in cat.datasets if d.slug == "etth1")
        assert len(etth1_dto.aliases) == 2
        assert {p.paper_id for p in etth1_dto.source_papers} == {"W1", "W2"}
        assert list(tmp_path.glob("*.tmp")) == []


# ---------------------------------------------------------------------------
# 2. [边界值分析 BVA] 0/1/20 条有序渲染、超大 64 位体积、超长字段
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("count", [1, 20])
def test_tc_t11_bva_001_deterministic_dataset_id_ordering(tmp_path: Path, count: int) -> None:
    """TC-T11-BVA-001 [BVA/正常输入] 1 条与 20 条数据集均按 dataset_id 严格升序确定性输出。"""
    with _new_session() as session:
        for idx in range(count):
            session.add(
                Dataset(
                    slug=f"ds_{idx:02d}",
                    name=f"DS-{idx:02d}",
                    normalized_name=f"ds{idx:02d}",
                    acquisition_type="direct_download",
                    access_method="直链",
                    status="pending",
                )
            )
        session.commit()

        res = render_local_docs(session, tmp_path)
        ids = [d.dataset_id for d in res.catalog.datasets]
        assert len(ids) == count
        assert ids == sorted(ids)


def test_tc_t11_bva_002_max_length_summary_and_huge_file_size(tmp_path: Path) -> None:
    """TC-T11-BVA-002 [BVA/正常输入] 2048 字符上限简介与 >10GB 文件大小完整落盘无截断。"""
    long_summary = "时" * 2048
    with _new_session() as session:
        session.add(
            Dataset(
                slug="huge",
                name="HugeTS",
                normalized_name="hugets",
                acquisition_type="direct_download",
                access_method="直链",
                status="downloaded",
                mirror_path="/ts_dataset_mirror/datasets/huge/huge.tar.gz",
                file_size=12_884_901_888,
                sha256="c" * 64,
                summary=long_summary,
            )
        )
        session.commit()

        res = render_local_docs(session, tmp_path)
        assert "12884901888" in res.downloads_path.read_text(encoding="utf-8")
        assert res.catalog.datasets[0].summary == long_summary


# ---------------------------------------------------------------------------
# 3. [信息缺失] EP：待补全字段原样输出
# ---------------------------------------------------------------------------


def test_tc_t11_ep_003_missing_enrichment_and_empty_failures_never_fabricated(tmp_path: Path) -> None:
    """TC-T11-EP-003 [EP/信息缺失] domain='待补全'、summary='' 时原样渲染不编造描述。"""
    with _new_session() as session:
        session.add(
            Dataset(
                slug="solar",
                name="Solar",
                normalized_name="solar",
                acquisition_type="manual_or_unknown",
                access_method="待补充",
                status="pending",
            )
        )
        session.commit()

        res = render_local_docs(session, tmp_path)
        assert res.catalog.datasets[0].domain == "待补全"
        assert res.catalog.datasets[0].summary == ""
        assert "待补全" in res.manifest_path.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# 4. [信息矛盾] DT 判定表：status × mirror_path × failure_log_state 全组合矩阵
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("status", "mirror_path", "failure_log_mode", "should_pass"),
    [
        ("pending", "", "none", True),
        ("running", "", "none", True),
        ("downloaded", "/ts_dataset_mirror/datasets/x/x.csv", "none", True),
        ("downloaded", "/ts_dataset_mirror/datasets/x/x.csv", "resolved", True),
        ("downloaded", "", "none", False),          # 矛盾：已下载却无网盘路径
        ("downloaded", "   ", "none", False),       # 矛盾：已下载但路径为空白
        ("failed", "", "unresolved", True),
        ("failed", "", "none", False),              # 矛盾：失败状态却无失败台账
        ("failed", "", "resolved", False),          # 矛盾：失败状态但仅有已修复台账
    ],
)
def test_tc_t11_dt_001_consistency_decision_table(
    tmp_path: Path,
    status: str,
    mirror_path: str,
    failure_log_mode: str,
    should_pass: bool,
) -> None:
    """TC-T11-DT-001 [DT/信息矛盾] 穷举 status × mirror_path × FAILURE_LOGS 状态一致性判定表。"""
    with _new_session() as session:
        ds = Dataset(
            slug="dt_ds",
            name="DT-DS",
            normalized_name="dtds",
            acquisition_type="direct_download",
            access_method="直链",
            status=status,
            mirror_path=mirror_path,
        )
        session.add(ds)
        session.commit()
        session.refresh(ds)

        if failure_log_mode in ("unresolved", "resolved"):
            session.add(BatchJob(batch_id="b_dt", thread_id="t_dt"))
            session.commit()
            item = BatchItem(batch_id="b_dt", dataset_id=ds.dataset_id, branch_type="direct_download", retry_count=3)
            session.add(item)
            session.commit()
            session.refresh(item)
            session.add(
                FailureLog(
                    dataset_id=ds.dataset_id,
                    item_id=item.item_id,
                    dataset_name="DT-DS",
                    error_reason="err",
                    resolved=(failure_log_mode == "resolved"),
                )
            )
            session.commit()

        if should_pass:
            res = render_local_docs(session, tmp_path)
            assert res.catalog.total_datasets == 1
        else:
            with pytest.raises(DocSyncConsistencyError):
                render_local_docs(session, tmp_path)


# ---------------------------------------------------------------------------
# 5. [状态转换 ST] 全生命周期重渲染，4 份文档零陈旧残留
# ---------------------------------------------------------------------------


def test_tc_t11_st_001_rerender_across_full_dataset_lifecycle(tmp_path: Path) -> None:
    """TC-T11-ST-001 [ST/正常输入] pending → failed → 重下修复(pending) → downloaded 全状态重渲染强同步。"""
    with _new_session() as session:
        ds = Dataset(slug="etth2", name="ETTh2", normalized_name="etth2", acquisition_type="direct_download", access_method="直链")
        job = BatchJob(batch_id="b_st", thread_id="t_st")
        session.add_all([ds, job])
        session.commit()
        session.refresh(ds)

        # 阶段 1: pending
        r1 = render_local_docs(session, tmp_path)
        assert "ETTh2" not in r1.downloads_path.read_text(encoding="utf-8")

        # 阶段 2: failed + 未修复日志
        item = BatchItem(batch_id="b_st", dataset_id=ds.dataset_id, branch_type="direct_download", retry_count=3)
        session.add(item)
        session.commit()
        session.refresh(item)
        log = FailureLog(dataset_id=ds.dataset_id, item_id=item.item_id, dataset_name="ETTh2", error_reason="net err")
        ds.status = "failed"
        session.add(log)
        session.commit()
        r2 = render_local_docs(session, tmp_path)
        assert "未修复" in r2.failures_path.read_text(encoding="utf-8")

        # 阶段 3: 触发重下成功 → downloaded & FailureLog.resolved=True
        ds.status = "downloaded"
        ds.mirror_path = "/ts_dataset_mirror/datasets/etth2/ETTh2.csv"
        ds.file_size = 512
        log.resolved = True
        session.commit()
        r3 = render_local_docs(session, tmp_path)
        assert "ETTh2" in r3.downloads_path.read_text(encoding="utf-8")
        assert "已修复" in r3.failures_path.read_text(encoding="utf-8")
        assert r3.catalog.downloaded_count == 1


# ---------------------------------------------------------------------------
# 6. [异常输出] EG 错误推测：全字段 Markdown 注入、换行与控制符清洗
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw_text", "expected_escaped"),
    [
        ("A|B|C", r"A\|B\|C"),
        ("Line1\nLine2", "Line1<br/>Line2"),
        ("Win1\r\nWin2", "Win1<br/>Win2"),
        ("Ctrl\x00\x07\x1fEnd", "CtrlEnd"),
    ],
)
def test_tc_t11_eg_001_markdown_injection_and_control_chars_sanitized(
    tmp_path: Path,
    raw_text: str,
    expected_escaped: str,
) -> None:
    """TC-T11-EG-001 [EG/异常输出] 竖线、LF/CRLF 换行及 ASCII 控制符在渲染时被安全转义清洗。"""
    with _new_session() as session:
        session.add(
            Dataset(
                slug="esc",
                name=raw_text,
                normalized_name="esc",
                acquisition_type="direct_download",
                access_method=raw_text,
                summary=raw_text,
                status="pending",
            )
        )
        session.commit()

        res = render_local_docs(session, tmp_path)
        md = res.manifest_path.read_text(encoding="utf-8")
        assert expected_escaped in md
        assert "\x00" not in md and "\x07" not in md and "\x1f" not in md
        CatalogJson.model_validate_json(res.catalog_path.read_text(encoding="utf-8"))


def test_tc_t11_eg_002_failure_reason_sanitized_and_ordered_desc(tmp_path: Path) -> None:
    """TC-T11-EG-002 [EG/异常输出] 同数据集多条失败日志按时间倒序渲染，且 error_reason 竖线/换行被清洗。"""
    with _new_session() as session:
        ds = Dataset(slug="f_multi", name="FMulti", normalized_name="fmulti", acquisition_type="direct_download", access_method="u", status="failed")
        job = BatchJob(batch_id="b_m", thread_id="t_m")
        session.add_all([ds, job])
        session.commit()
        session.refresh(ds)
        item = BatchItem(batch_id="b_m", dataset_id=ds.dataset_id, branch_type="direct_download", retry_count=3)
        session.add(item)
        session.commit()
        session.refresh(item)
        session.add_all([
            FailureLog(
                dataset_id=ds.dataset_id, item_id=item.item_id, dataset_name="FMulti",
                error_reason="old | error\nline2", failed_at=datetime(2026, 12, 29, 8, 0, 0),
            ),
            FailureLog(
                dataset_id=ds.dataset_id, item_id=item.item_id, dataset_name="FMulti",
                error_reason="newest | timeout", failed_at=datetime(2026, 12, 30, 9, 0, 0),
            ),
        ])
        session.commit()

        res = render_local_docs(session, tmp_path)
        md = res.failures_path.read_text(encoding="utf-8")
        assert r"old \| error<br/>line2" in md
        assert r"newest \| timeout" in md
        assert md.index("newest") < md.index("old")


def test_tc_t11_eg_003_idempotent_repeated_render_clean(tmp_path: Path) -> None:
    """TC-T11-EG-003 [EG/正常输入] 连续多次调用 render_local_docs 幂等覆盖，数据行完全一致且无残留 .tmp。"""
    with _new_session() as session:
        session.add(Dataset(slug="idem", name="Idem", normalized_name="idem", acquisition_type="direct_download", access_method="u"))
        session.commit()

        r1 = render_local_docs(session, tmp_path)
        r2 = render_local_docs(session, tmp_path)
        assert r1.catalog.datasets == r2.catalog.datasets
        assert list(tmp_path.glob("*.tmp")) == []


# ---------------------------------------------------------------------------
# 7. [服务超时] BVA/ST：os.replace 瞬时锁重试恢复 & 持久锁回退保留旧文件
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("err_cls", [PermissionError, TimeoutError])
def test_tc_t11_st_002_atomic_replace_retries_and_preserves_old_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    err_cls: type[Exception],
) -> None:
    """TC-T11-ST-002 [ST/服务超时] 模拟范围：monkeypatch 模拟本地 os.replace 抛出 PermissionError/TimeoutError，不涉网络。"""
    with _new_session() as session:
        session.add(Dataset(slug="etth2", name="ETTh2", normalized_name="etth2", acquisition_type="direct_download", access_method="直链"))
        session.commit()

        first = render_local_docs(session, tmp_path)

        # 场景 A：前 2 次 os.replace 失败，第 3 次成功
        real_replace = os.replace
        attempts = {"count": 0}

        def flaky_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
            if Path(dst).name == "数据集清单.md" and attempts["count"] < 2:
                attempts["count"] += 1
                raise err_cls("locked temporarily")
            real_replace(src, dst)

        monkeypatch.setattr(os, "replace", flaky_replace)
        render_local_docs(session, tmp_path, replace_retries=3, retry_wait_seconds=0.0)
        assert attempts["count"] == 2
        baseline_before_b = first.manifest_path.read_text(encoding="utf-8")

        # 场景 B：持续锁占用超出重试上限，旧版完整文件未被破坏且无 .tmp 残留
        def always_locked(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
            raise err_cls("locked permanently")

        monkeypatch.setattr(os, "replace", always_locked)
        with pytest.raises(err_cls):
            render_local_docs(session, tmp_path, replace_retries=3, retry_wait_seconds=0.0)

        assert first.manifest_path.read_text(encoding="utf-8") == baseline_before_b
        assert list(tmp_path.glob("*.tmp")) == []
