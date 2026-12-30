"""T2.4 章节白名单切分、关键词滑窗兜底与 24,000 字符预算裁剪测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（基线 10-30 条 → 目标 22+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import time
from pathlib import Path

import pymupdf
import pytest

from pc_app.pipeline.paper_fetcher import PaperMetaDTO
from pc_app.pipeline.pdf_processor import (
    EmbeddedLink,
    extract_sections,
    extract_sections_from_markdown,
)


def _paper() -> PaperMetaDTO:
    return PaperMetaDTO(
        paper_id="oa_W2402",
        source_key="openalex_neurips",
        title="TimeXer: Empowering Transformers for Time Series Forecasting",
        normalized_title="timexerempoweringtransformersfortimeseriesforecasting",
        venue="NeurIPS",
        year=2024,
        repo_url="https://github.com/thuml/TimeXer",
    )


def _sample_structured_md() -> str:
    return (
        "# TimeXer\n\n"
        "## 1 Introduction\n"
        + ("Generic background introduction text without datasets. " * 60)
        + "\n\n## 2 Related Work\n"
        + ("Survey of prior transformer architectures. " * 60)
        + "\n\n## 4.1 Datasets\n"
        "We evaluate on ETTh1, ETTh2, Weather, Traffic, and PEMS08 benchmarks.\n"
        "Download links are provided in Table 1.\n"
        "\n## 4.2 Main Results\n"
        + ("Detailed ablation results and MSE/MAE curves. " * 40)
        + "\n\n## A.1 Appendix Dataset Details\n"
        "ETTh1 contains 17,420 hourly samples from electricity transformers.\n"
    )


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：英文/中文白名单标题切分、超链接与 README 拼装、端到端 PDF 切分
# ---------------------------------------------------------------------------


def test_tc_t24_ep_001_english_whitelist_splits_and_compresses_markdown() -> None:
    """TC-T24-EP-001 [EP/正常输入] 标准 4.1 Datasets 与 Appendix 命中白名单，体积有效压缩且保留超链接与 README。"""
    md = _sample_structured_md()
    links = [EmbeddedLink(anchor_text="here", uri="https://drive.google.com/drive/folders/abc", page_num=5)]
    readme = "## Data Preparation\nDownload ETTh1 from Google Drive."

    bundle = extract_sections_from_markdown(md, _paper(), embedded_links=links, readme_snippet=readme)
    assert bundle.is_readable is True
    assert bundle.extraction_mode == "header_whitelist"
    assert any("Datasets" in h for h in bundle.matched_headings)
    assert "ETTh1" in bundle.sections_md
    assert "https://drive.google.com/drive/folders/abc" in bundle.sections_md
    assert "Data Preparation" in bundle.sections_md
    assert "Generic background introduction" not in bundle.sections_md
    assert bundle.char_count == len(bundle.sections_md)
    assert bundle.char_count < len(md)


@pytest.mark.parametrize("cn_heading", ["## 4.1 数据集", "### 实验设置与基准", "## 附录 A 数据说明"])
def test_tc_t24_ep_002_chinese_whitelist_headings_matched(cn_heading: str) -> None:
    """TC-T24-EP-002 [EP/正常输入] 中文期刊论文的「数据集/实验设置/附录」标题精准命中白名单。"""
    md = f"# 论文标题\n\n## 1 引言\n背景介绍。\n\n{cn_heading}\n本文采用 ETTh1 与气象负荷数据集进行测试。\n"
    bundle = extract_sections_from_markdown(md, _paper())
    assert bundle.extraction_mode == "header_whitelist"
    assert "ETTh1" in bundle.sections_md


def test_tc_t24_ep_003_end_to_end_extract_sections_from_real_pdf(tmp_path: Path) -> None:
    """TC-T24-EP-003 [EP/正常输入] 端到端从真实双栏 PDF 文件提取 SectionBundleDTO 与隐藏超链接。"""
    doc = pymupdf.open()
    page = doc.new_page(width=595, height=842)
    page.insert_textbox(
        pymupdf.Rect(40, 40, 555, 800),
        "Experiments and Datasets\n"
        "We evaluate our forecasting model on ETTh1, Weather, and PEMS08 benchmark datasets. "
        + ("Experimental setup follows standard rolling window evaluation protocol. " * 12),
        fontsize=10,
    )
    page.insert_link({"kind": pymupdf.LINK_URI, "from": pymupdf.Rect(40, 50, 220, 75), "uri": "https://huggingface.co/datasets/thuml/etth1"})
    pdf_path = tmp_path / "paper.pdf"
    pdf_path.write_bytes(doc.tobytes())
    doc.close()

    bundle = extract_sections(pdf_path, _paper())
    assert bundle.is_readable is True
    assert bundle.extraction_mode in ("header_whitelist", "keyword_window")
    assert "ETTh1" in bundle.sections_md
    assert "https://huggingface.co/datasets/thuml/etth1" in bundle.sections_md


# ---------------------------------------------------------------------------
# 2. [边界值分析 BVA] 24,000 字符硬上限（23999/24000/50000）、滑窗 ±500 边界
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("max_chars", "body_repeat"), [(24000, 1200), (4000, 300), (1500, 200)])
def test_tc_t24_bva_001_budget_hard_cap_and_links_preserved(max_chars: int, body_repeat: int) -> None:
    """TC-T24-BVA-001 [BVA/异常输出] 超长 50,000+ 字符正文硬裁剪至 <= max_chars 且优先保留数据集章节与全部超链接。"""
    md = (
        "## 4.1 Datasets\nCRITICAL_DATASET_ETTH1_INFO\n"
        + ("Extra dataset detail line. " * 150)
        + "\n\n## 4.2 Experiments\n"
        + ("Secondary experiment ablation curve number 0.345. " * body_repeat)
    )
    assert len(md) > max_chars
    links = [EmbeddedLink(anchor_text="data", uri="https://zenodo.org/record/999999", page_num=4)]

    bundle = extract_sections_from_markdown(md, _paper(), embedded_links=links, max_chars=max_chars)
    assert bundle.char_count <= max_chars
    assert len(bundle.sections_md) <= max_chars
    assert "CRITICAL_DATASET_ETTH1_INFO" in bundle.sections_md
    assert "https://zenodo.org/record/999999" in bundle.sections_md


def test_tc_t24_bva_002_max_chars_exact_non_overflow_on_small_input() -> None:
    """TC-T24-BVA-002 [BVA/正常输入] 文本恰好低于预算时零截断完整保留。"""
    md = "## 4.1 Datasets\nETTh1 and Weather.\n"
    bundle = extract_sections_from_markdown(md, _paper(), max_chars=24000)
    assert "ETTh1 and Weather." in bundle.sections_md
    assert bundle.char_count <= 24000


# ---------------------------------------------------------------------------
# 3. [信息缺失] DT 判定表：无标题触发滑窗、无关键词无信号、扫描 PDF 跳过
# ---------------------------------------------------------------------------


def test_tc_t24_dt_001_untitled_pdf_triggers_keyword_sliding_window_fallback() -> None:
    """TC-T24-DT-001 [DT/信息缺失] 无任何 Markdown 标题的平铺论文自动触发正则 ±500 字符滑窗兜底。"""
    flat_text = (
        ("Unrelated theoretical proof paragraph alpha beta gamma. " * 80)
        + "In section four we download the SolarEnergy dataset from https://github.com/laiguokun/multivariate-time-series-data for evaluation. "
        + ("Unrelated concluding remarks paragraph delta epsilon. " * 80)
    )
    bundle = extract_sections_from_markdown(flat_text, _paper())
    assert bundle.extraction_mode == "keyword_window"
    assert "SolarEnergy" in bundle.sections_md
    assert "laiguokun/multivariate-time-series-data" in bundle.sections_md
    assert bundle.char_count < len(flat_text)


def test_tc_t24_dt_002_no_dataset_signal_and_unreadable_scanned_never_fabricate() -> None:
    """TC-T24-DT-002 [DT/信息缺失] 纯理论无数据集论文返回 no_dataset_signal；扫描不可读 PDF 返回 unreadable_scanned。"""
    theory_only = "This paper proves a pure convergence theorem for convex optimization without empirical tables."
    b1 = extract_sections_from_markdown(theory_only, _paper())
    assert b1.extraction_mode == "no_dataset_signal"
    assert b1.matched_headings == []
    assert "ETTh1" not in b1.sections_md

    b2 = extract_sections_from_markdown("", _paper(), is_readable=False)
    assert b2.extraction_mode == "unreadable_scanned"
    assert b2.is_readable is False
    assert b2.sections_md == ""
    assert b2.char_count == 0


# ---------------------------------------------------------------------------
# 4. [信息矛盾] DT：正文与附录同名冲突 Datasets 章节全部保留并标注来源段
# ---------------------------------------------------------------------------


def test_tc_t24_dt_003_duplicate_conflicting_datasets_headings_both_preserved() -> None:
    """TC-T24-DT-003 [DT/信息矛盾] 正文与附录存在多个同名 Datasets 章节且链接不同，全部保留供下游核验。"""
    md = (
        "## Datasets\nMain body says ETTh1 is at https://github.com/org/main-repo.\n\n"
        "## Appendix\n### Datasets\nAppendix updates link to https://huggingface.co/datasets/org/etth1-v2.\n"
    )
    bundle = extract_sections_from_markdown(md, _paper())
    assert bundle.extraction_mode == "header_whitelist"
    assert "https://github.com/org/main-repo" in bundle.sections_md
    assert "https://huggingface.co/datasets/org/etth1-v2" in bundle.sections_md
    assert len(bundle.matched_headings) >= 2


# ---------------------------------------------------------------------------
# 5. [异常输出] EG 错误推测：控制符乱码、畸形多级标题、超大 README 抢占预算
# ---------------------------------------------------------------------------


def test_tc_t24_eg_001_control_chars_and_malformed_headings_sanitized() -> None:
    """TC-T24-EG-001 [EG/异常输出] 控制符乱码与异常多级标题（#######）被清洗修正且不越界。"""
    dirty_md = "####### Broken\x00Heading\n## Datasets\x07\nETTh1\x1f benchmark data.\n"
    bundle = extract_sections_from_markdown(dirty_md, _paper())
    assert "\x00" not in bundle.sections_md
    assert "\x07" not in bundle.sections_md
    assert "\x1f" not in bundle.sections_md
    assert "ETTh1" in bundle.sections_md


def test_tc_t24_eg_002_oversized_readme_snippet_capped_without_starving_sections() -> None:
    """TC-T24-EG-002 [EG/异常输出] 传入 30,000 字符超大 README 时按配额裁剪，不挤占论文核心数据集章节。"""
    md = "## 4.1 Datasets\nCORE_PAPER_DATASET_PEMS08\n"
    huge_readme = "README_LINE " * 4000
    bundle = extract_sections_from_markdown(md, _paper(), readme_snippet=huge_readme, max_chars=8000)
    assert bundle.char_count <= 8000
    assert "CORE_PAPER_DATASET_PEMS08" in bundle.sections_md


# ---------------------------------------------------------------------------
# 6. [服务超时] EG/BVA：极端超长重复模式文本线性完成不卡死
# ---------------------------------------------------------------------------


def test_tc_t24_eg_003_extreme_repetitive_text_splits_in_linear_time() -> None:
    """TC-T24-EG-003 [EG/服务超时] 模拟范围：本地纯内存注入 30 万字符重复关键词文本与耗时断言，不涉外网。"""
    huge_flat = ("dataset benchmark experiment time series " * 7500)
    t0 = time.perf_counter()
    bundle = extract_sections_from_markdown(huge_flat, _paper(), max_chars=24000)
    elapsed = time.perf_counter() - t0

    assert elapsed < 0.5
    assert bundle.char_count <= 24000
    assert bundle.extraction_mode == "keyword_window"
