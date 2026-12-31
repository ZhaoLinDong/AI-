"""T0.2 共享领域模型与确定性名称归一化测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（10-30 条）+ 核心高风险数据契约加成（+30%-50% → 目标 40+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、EG（错误推测）。
"""

from __future__ import annotations

import re
import time

import pytest
from pydantic import ValidationError

from shared.normalizer import normalize_name, to_slug
from shared.schemas import (
    STANDARD_TS_DOMAINS,
    BatchExecutionPlan,
    BatchTaskPlanItem,
    BuildCommandPlan,
    CatalogJson,
    DatasetDTO,
    DatasetEnrichment,
    ExtractedDatasetItem,
    PaperDatasetExtractionResult,
)

SLUG_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]{0,126}$")


def _sample_item(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "name": "ETTh1",
        "aliases": ["ETT-h1"],
        "acquisition_type": "direct_download",
        "access_url": "https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETT-small/ETTh1.csv",
        "access_method": "GitHub 官方直链下载 CSV",
        "source_repo": "https://github.com/zhouhaoyi/ETDataset",
        "evidence": "We conduct experiments on ETTh1 benchmark.",
    }
    base.update(overrides)
    return base


def _sample_task(dataset_id: int = 1, **overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "dataset_id": dataset_id,
        "slug": f"etth{dataset_id}",
        "branch_type": "direct_download",
        "source_url": "https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETTh1.csv",
        "download_tool": "httpx",
        "target_mirror_dir": f"/ts_dataset_mirror/datasets/etth{dataset_id}/",
        "plan_rationale": "CSV 直链采用 httpx 下载",
    }
    base.update(overrides)
    return base


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：归一化、Slug、12 标准领域与全部核心 DTO
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("ETTh1", "etth1"),
        ("ETT-h1", "etth1"),
        ("ett_h1", "etth1"),
        ("  ETTh1  ", "etth1"),
        ("ett.h1", "etth1"),
        ("PeMS (08)", "pems08"),
        ("中国电力-负荷_2025", "中国电力负荷2025"),
        ("   ---___   ", ""),
    ],
)
def test_tc_t02_ep_001_normalize_name_equivalence_classes(raw: str, expected: str) -> None:
    """TC-T02-EP-001 [EP/正常输入] 覆盖大小写、连字符/下划线/括号/中英文及纯空白等价类。"""
    assert normalize_name(raw) == expected


@pytest.mark.parametrize(
    ("raw", "expected_exact"),
    [
        ("ETTh1", "etth1"),
        ("ETT-h1", "ett-h1"),
        ("Solar--Energy 2025", "solar-energy-2025"),
        ("__PEMS_08__", "pems_08"),
    ],
)
def test_tc_t02_ep_002_to_slug_ascii_variants(raw: str, expected_exact: str) -> None:
    """TC-T02-EP-002 [EP/正常输入] ASCII 名称转为合法小写目录 Slug 且匹配正则。"""
    slug = to_slug(raw)
    assert slug == expected_exact
    assert SLUG_PATTERN.match(slug)


def test_tc_t02_ep_003_to_slug_cjk_deterministic_and_distinct() -> None:
    """TC-T02-EP-003 [EP/正常输入] 纯中文名称生成确定性且彼此不碰撞的 ds-<hash> Slug。"""
    s1 = to_slug("电力负荷数据集")
    s1_repeat = to_slug("电力负荷数据集")
    s2 = to_slug("城市交通流量集")
    assert s1 == s1_repeat
    assert s1 != s2
    assert s1.startswith("ds-") and SLUG_PATTERN.match(s1)
    assert s2.startswith("ds-") and SLUG_PATTERN.match(s2)


@pytest.mark.parametrize("domain", STANDARD_TS_DOMAINS)
def test_tc_t02_ep_004_all_12_standard_ts_domains_accepted(domain: str) -> None:
    """TC-T02-EP-004 [EP/正常输入] 全部 12 项与前端筛选栏 1:1 对应的标准时序领域均通过校验。"""
    assert len(STANDARD_TS_DOMAINS) == 12
    enrichment = DatasetEnrichment(
        dataset_id=1,
        domain=domain,  # type: ignore[arg-type]
        summary="该数据集记录长期多变量时间序列观测指标，广泛用于中长期时序预测基准评测。",
    )
    assert enrichment.domain == domain


@pytest.mark.parametrize(
    ("branch_type", "download_tool"),
    [
        ("direct_download", "httpx"),
        ("direct_download", "datahugger"),
        ("direct_download", "gdown"),
        ("direct_download", "huggingface_hub"),
        ("code_build", "gitpython"),
    ],
)
def test_tc_t02_ep_005_batch_plan_build_plan_and_catalog_valid(branch_type: str, download_tool: str) -> None:
    """TC-T02-EP-005 [EP/正常输入] 批次规划、代码构建计划与 CatalogJson 完整契约校验通过。"""
    plan = BatchExecutionPlan(
        batch_id="batch_1",
        tasks=[BatchTaskPlanItem(**_sample_task(1, branch_type=branch_type, download_tool=download_tool))],
    )
    assert plan.tasks[0].download_tool == download_tool

    build = BuildCommandPlan(commands=["python scripts/build.py"], expected_output_relpath="data/out.csv")
    assert build.working_subdir == "."

    dto = DatasetDTO(
        dataset_id=1,
        slug="etth1",
        name="ETTh1",
        aliases=["ETT-h1"],
        acquisition_type="direct_download",
        access_url="https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETTh1.csv",
        access_method="GitHub 直链下载",
        status="downloaded",
        mirror_path="/ts_dataset_mirror/datasets/etth1/ETTh1.csv",
        file_size=1024,
        sha256="a" * 64,
        domain="能源与电力",
        summary="变压器油温时序数据集。",
    )
    catalog = CatalogJson(generated_at="2026-12-30T10:00:00Z", total_datasets=1, downloaded_count=1, datasets=[dto])
    assert catalog.downloaded_count == 1


# ---------------------------------------------------------------------------
# 2. [边界值分析 BVA] 临界值 min-1 / min / max / max+1
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("field", "value", "should_pass"),
    [
        ("name", "", False),
        ("name", "A", True),
        ("name", "A" * 128, True),
        ("name", "A" * 129, False),
        ("access_method", "a", False),
        ("access_method", "ab", True),
        ("access_method", "a" * 512, True),
        ("access_method", "a" * 513, False),
        ("evidence", "1234", False),
        ("evidence", "12345", True),
        ("evidence", "e" * 1000, True),
        ("evidence", "e" * 1001, False),
    ],
)
def test_tc_t02_bva_001_extracted_item_field_length_boundaries(
    field: str,
    value: str,
    should_pass: bool,
) -> None:
    """TC-T02-BVA-001 [BVA/异常输出] ExtractedDatasetItem 字段长度临界值精确验证。"""
    payload = _sample_item(**{field: value})
    if should_pass:
        assert getattr(ExtractedDatasetItem(**payload), field) == value
    else:
        with pytest.raises(ValidationError):
            ExtractedDatasetItem(**payload)


@pytest.mark.parametrize(("year", "should_pass"), [(1899, False), (1900, True), (2100, True), (2101, False)])
def test_tc_t02_bva_002_paper_year_boundaries(year: int, should_pass: bool) -> None:
    """TC-T02-BVA-002 [BVA/异常输出] 发表年份临界值 1899/1900/2100/2101 验证。"""
    kwargs = {"paper_id": "W1", "paper_title": "T", "venue": "ICLR", "year": year, "has_dataset": False, "datasets": []}
    if should_pass:
        assert PaperDatasetExtractionResult(**kwargs).year == year
    else:
        with pytest.raises(ValidationError):
            PaperDatasetExtractionResult(**kwargs)


@pytest.mark.parametrize(("length", "should_pass"), [(34, False), (35, True), (160, True), (161, False)])
def test_tc_t02_bva_003_enrichment_summary_length_boundaries(length: int, should_pass: bool) -> None:
    """TC-T02-BVA-003 [BVA/异常输出] M4 中文简介长度临界值 34/35/160/161 验证。"""
    summary = "数" * length
    if should_pass:
        assert len(DatasetEnrichment(dataset_id=1, domain="能源与电力", summary=summary).summary) == length
    else:
        with pytest.raises(ValidationError):
            DatasetEnrichment(dataset_id=1, domain="能源与电力", summary=summary)


@pytest.mark.parametrize(("count", "batch_pass", "build_pass"), [(0, False, False), (1, True, True), (5, True, True), (6, True, False)])
def test_tc_t02_bva_004_batch_and_build_list_count_boundaries(
    count: int, batch_pass: bool, build_pass: bool
) -> None:
    """TC-T02-BVA-004 [BVA/异常输出] 动态容量批次任务数 (>=1) 与构建命令数 (1~5) 临界值验证。"""
    tasks = [BatchTaskPlanItem(**_sample_task(i + 1)) for i in range(count)]
    commands = [f"python step_{i}.py" for i in range(count)]
    if batch_pass:
        assert len(BatchExecutionPlan(batch_id="b1", tasks=tasks).tasks) == count
    else:
        with pytest.raises(ValidationError):
            BatchExecutionPlan(batch_id="b1", tasks=tasks)
    if build_pass:
        assert len(BuildCommandPlan(commands=commands, expected_output_relpath="out.csv").commands) == count
    else:
        with pytest.raises(ValidationError):
            BuildCommandPlan(commands=commands, expected_output_relpath="out.csv")


def test_tc_t02_bva_005_to_slug_max_length_127_truncation() -> None:
    """TC-T02-BVA-005 [BVA/正常输入] 超长 ASCII 名称转 Slug 严格截断在 127 字符内。"""
    assert len(to_slug("a" * 127)) == 127
    assert len(to_slug("a" * 200)) == 127


# ---------------------------------------------------------------------------
# 3. [信息缺失] EP：缺失 URL / 仓库 / 数据集时绝不擅自补全
# ---------------------------------------------------------------------------


def test_tc_t02_ep_006_missing_urls_preserved_empty() -> None:
    """TC-T02-EP-006 [EP/信息缺失] 论文未提供下载链接与仓库时保留空串，绝不补全假链接。"""
    item = ExtractedDatasetItem(
        name="PrivateGrid",
        acquisition_type="manual_or_unknown",
        access_method="论文仅提及名称未给公开下载方式",
        evidence="We test on PrivateGrid dataset.",
    )
    assert item.access_url == ""
    assert item.source_repo == ""
    assert item.aliases == []


# ---------------------------------------------------------------------------
# 4. [信息矛盾] DT 判定表：has_dataset × datasets 全 4 组合 & 分支×链接冲突
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("has_dataset", "with_items", "should_pass"),
    [
        (True, True, True),
        (False, False, True),
        (False, True, False),   # 矛盾：宣称无数据集却含列表
        (True, False, False),   # 矛盾：宣称有数据集但列表为空
    ],
)
def test_tc_t02_dt_001_has_dataset_vs_datasets_decision_table(
    has_dataset: bool,
    with_items: bool,
    should_pass: bool,
) -> None:
    """TC-T02-DT-001 [DT/信息矛盾] 判定表穷举 has_dataset × datasets 全 4 种组合。"""
    items = [ExtractedDatasetItem(**_sample_item())] if with_items else []
    kwargs = {
        "paper_id": "W_DT",
        "paper_title": "Decision Table Test",
        "venue": "NeurIPS",
        "year": 2024,
        "has_dataset": has_dataset,
        "datasets": items,
    }
    if should_pass:
        res = PaperDatasetExtractionResult(**kwargs)
        assert res.has_dataset is has_dataset
    else:
        with pytest.raises(ValidationError, match="has_dataset"):
            PaperDatasetExtractionResult(**kwargs)


@pytest.mark.parametrize(
    ("acquisition_type", "access_url", "should_pass"),
    [
        ("direct_download", "https://huggingface.co/datasets/x/y", True),
        ("direct_download", "", False),
        ("direct_download", "   ", False),
        ("code_build", "https://github.com/org/repo", True),
        ("code_build", "", True),
        ("manual_or_unknown", "", True),
    ],
)
def test_tc_t02_dt_002_acquisition_type_vs_url_decision_table(
    acquisition_type: str,
    access_url: str,
    should_pass: bool,
) -> None:
    """TC-T02-DT-002 [DT/信息矛盾] 获取分支与 access_url 判定表验证。"""
    payload = _sample_item(acquisition_type=acquisition_type, access_url=access_url)
    if should_pass:
        assert ExtractedDatasetItem(**payload).acquisition_type == acquisition_type
    else:
        with pytest.raises(ValidationError, match="direct_download"):
            ExtractedDatasetItem(**payload)


# ---------------------------------------------------------------------------
# 5. [异常输出] EG 错误推测：占位符 URL、非法枚举、非法正则与错误类型
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_url",
    [
        "https://example.com/etth1.csv",
        "https://EXAMPLE.COM/data.zip",
        "https://github.com/your-repo/dataset",
        "https://placeholder.org/file.csv",
        "https://xxx.com/data",
        "http://.../dataset.csv",
    ],
)
@pytest.mark.parametrize("field", ["access_url", "source_repo"])
def test_tc_t02_eg_001_all_placeholder_urls_rejected(field: str, bad_url: str) -> None:
    """TC-T02-EG-001 [EG/异常输出] 穷举全部占位符 URL 变体（含大小写）在两字段均被拦截。"""
    payload = _sample_item(**{field: f"  {bad_url}  "})
    with pytest.raises(ValidationError, match="占位符"):
        ExtractedDatasetItem(**payload)


@pytest.mark.parametrize("bad_domain", ["电网负荷", "交通", "Weather", "待补全", ""])
def test_tc_t02_eg_002_non_standard_domains_rejected(bad_domain: str) -> None:
    """TC-T02-EG-002 [EG/异常输出] M4 输出任何非 12 项标准枚举领域名均被拦截。"""
    with pytest.raises(ValidationError):
        DatasetEnrichment(
            dataset_id=1,
            domain=bad_domain,  # type: ignore[arg-type]
            summary="该数据集记录长期多变量时间序列观测指标，广泛用于中长期时序预测基准评测。",
        )


@pytest.mark.parametrize("bad_slug", ["-etth1", "ETTh1", "ett/h1", ""])
def test_tc_t02_eg_003_invalid_batch_slug_and_mirror_dir_rejected(bad_slug: str) -> None:
    """TC-T02-EG-003 [EG/异常输出] 非法 Slug 与越界/缺尾斜杠网盘路径均被正则拦截。"""
    with pytest.raises(ValidationError):
        BatchTaskPlanItem(**_sample_task(1, slug=bad_slug))


@pytest.mark.parametrize(
    "bad_dir",
    ["/wrong_root/datasets/etth1/", "/ts_dataset_mirror/datasets/etth1", "/ts_dataset_mirror/datasets/ETTh1/"],
)
def test_tc_t02_eg_004_invalid_target_mirror_dir_rejected(bad_dir: str) -> None:
    """TC-T02-EG-004 [EG/异常输出] 非规范 target_mirror_dir 被拦截。"""
    with pytest.raises(ValidationError):
        BatchTaskPlanItem(**_sample_task(1, target_mirror_dir=bad_dir))


def test_tc_t02_eg_005_wrong_field_types_rejected() -> None:
    """TC-T02-EG-005 [EG/异常输出] 模型返回非列表 aliases 或非整型 year 被拦截。"""
    with pytest.raises(ValidationError):
        ExtractedDatasetItem(**_sample_item(aliases="not-a-list"))
    with pytest.raises(ValidationError):
        PaperDatasetExtractionResult(
            paper_id="W1",
            paper_title="T",
            venue="ICML",
            year="twenty-twenty",  # type: ignore[arg-type]
            has_dataset=False,
            datasets=[],
        )


# ---------------------------------------------------------------------------
# 6. [服务超时] EG/BVA：极端超长输入零 ReDoS 回溯卡死
# ---------------------------------------------------------------------------


def test_tc_t02_eg_006_extreme_input_no_redos_timeout() -> None:
    """TC-T02-EG-006 [EG/服务超时] 模拟范围：本地内存注入 15 万字符重复分隔符串与耗时断言，不涉外网。"""
    evil_raw = "a-_" * 50000
    t0 = time.perf_counter()
    norm = normalize_name(evil_raw)
    slug = to_slug(evil_raw)
    elapsed = time.perf_counter() - t0

    assert elapsed < 0.25
    assert len(norm) == 50000
    assert len(slug) == 127
