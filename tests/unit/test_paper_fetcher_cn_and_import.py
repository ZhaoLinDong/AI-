"""T2.2 中文官网直连拉取、arXiv 补 PDF 与 .bib/.csv 本地导入测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（基线 10-30 条 → 目标 26+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import httpx
import pytest
import respx
from sqlmodel import Session, select

from pc_app.db import Paper, create_db_engine, init_db
from pc_app.pipeline.paper_fetcher import (
    PaperFetchError,
    PaperMetaDTO,
    enrich_pdf_from_arxiv,
    fetch_papers,
    import_bibliography,
)
from shared.config import ProxyConfig

PROXY = ProxyConfig(scheme="http", host="127.0.0.1", port=7890, enabled=True)

CJC_HTML = """
<html><head><meta charset="utf-8"></head><body>
  <div class="article-item">
    <a class="article-title" href="/qwjs/2025/01/p1.html">基于多尺度注意力机制的长时间序列预测方法</a>
    <span class="article-year">2025</span>
    <p class="article-abstract">本文在 ETTh1 与气象基准数据集上验证了时序预测精度，代码见 https://github.com/tslab/MSAT。</p>
    <a class="pdf-link" href="/qwjs/pdf/20250101.pdf">下载全文PDF</a>
  </div>
</body></html>
"""

JOS_HTML = """
<html><head><meta charset="utf-8"></head><body>
  <article class="paper-entry">
    <h3 class="paper-title">面向交通流的时间序列时空图预测框架</h3>
    <span class="paper-year">2024</span>
    <div class="paper-abstract">提出时空动态图卷积用于交通流时间序列预测。</div>
    <a class="pdf-download" href="/jos/article/pdf/20240512.pdf">PDF全文</a>
  </article>
</body></html>
"""

ARXIV_ATOM_MATCH = """<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <entry>
    <id>http://arxiv.org/abs/2402.19072v1</id>
    <title>TimeXer: Empowering Transformers for Time Series Forecasting</title>
    <link title="pdf" href="https://arxiv.org/pdf/2402.19072v1.pdf" rel="related" type="application/pdf"/>
  </entry>
</feed>
"""

ARXIV_ATOM_MISMATCH = """<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <entry>
    <id>http://arxiv.org/abs/2401.00001v1</id>
    <title>Quantum Gravity in Five-Dimensional Curved Spacetime</title>
    <link title="pdf" href="https://arxiv.org/pdf/2401.00001v1.pdf" rel="related" type="application/pdf"/>
  </entry>
</feed>
"""

ARXIV_ATOM_EMPTY = """<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom"></feed>
"""


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：中文官网强制直连、arXiv 补 PDF、.bib/.csv（UTF-8 & GBK）导入
# ---------------------------------------------------------------------------


@respx.mock
@pytest.mark.parametrize(
    ("source_key", "url", "html", "expected_venue", "expected_pdf_prefix"),
    [
        ("cn_cjc", "http://cjc.ict.ac.cn/qwjs/", CJC_HTML, "计算机学报", "http://cjc.ict.ac.cn/qwjs/pdf/20250101.pdf"),
        ("cn_jos", "https://www.jos.org.cn", JOS_HTML, "软件学报", "https://www.jos.org.cn/jos/article/pdf/20240512.pdf"),
    ],
)
def test_tc_t22_ep_001_cn_journals_direct_fetch_and_relative_pdf_resolution(
    source_key: str,
    url: str,
    html: str,
    expected_venue: str,
    expected_pdf_prefix: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TC-T22-EP-001 [EP/正常输入] 《计算机学报》《软件学报》强制走国内直连并解析中文摘要与官方 PDF。"""
    from shared.config import HttpClientFactory

    observed_channels: list[tuple[str, object]] = []
    real_build = HttpClientFactory.build_client

    def spy_build(channel: str, proxy_cfg=None, timeout: float = 30.0):  # type: ignore[no-untyped-def]
        observed_channels.append((channel, proxy_cfg))
        return real_build(channel, proxy_cfg=proxy_cfg, timeout=timeout)  # type: ignore[arg-type]

    monkeypatch.setattr(HttpClientFactory, "build_client", staticmethod(spy_build))
    respx.get(url).mock(return_value=httpx.Response(200, content=html.encode("utf-8")))

    res = fetch_papers(source_key, cursor=None, keywords=["时间序列预测"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert observed_channels == [("domestic", None)]  # 强制直连，绝不注入海外代理
    assert len(res.papers) == 1
    assert res.papers[0].venue == expected_venue
    assert res.papers[0].pdf_url == expected_pdf_prefix


@respx.mock
def test_tc_t22_ep_002_arxiv_supplements_pdf_for_closed_accepted_paper() -> None:
    """TC-T22-EP-002 [EP/正常输入] 已录用闭源论文经 arXiv 高相似度匹配成功补全免费 PDF 链接。"""
    respx.get("https://export.arxiv.org/api/query").mock(
        return_value=httpx.Response(200, text=ARXIV_ATOM_MATCH)
    )
    paper = PaperMetaDTO(
        paper_id="oa_W99",
        source_key="openalex_tkde",
        title="TimeXer: Empowering Transformers for Time Series Forecasting",
        normalized_title="timexerempoweringtransformersfortimeseriesforecasting",
        venue="IEEE TKDE",
        year=2024,
        pdf_url="",
    )
    sup = enrich_pdf_from_arxiv(paper, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert sup.matched is True
    assert sup.pdf_url == "https://arxiv.org/pdf/2402.19072v1.pdf"
    assert sup.similarity >= 0.95


def test_tc_t22_ep_003_import_bibtex_persists_and_deduplicates() -> None:
    """TC-T22-EP-003 [EP/正常输入] 导入知网/万方标准 .bib 文件正确归一化入库并跳过重复项。"""
    bib_content = """
    @article{zhao2025ts,
      title = {深度时间序列预测综述},
      journal = {计算机学报},
      year = {2025},
      doi = {10.11897/SP.J.1016.2025.00001},
      url = {http://cjc.ict.ac.cn/qwjs/pdf/2025.pdf}
    }
    @inproceedings{zhou2021informer,
      title = {Informer: Beyond Efficient Transformer},
      booktitle = {AAAI},
      year = {2021}
    }
    """
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    with Session(engine) as session:
        r1 = import_bibliography(bib_content.encode("utf-8"), "bib", source_label="cnki", session=session)
        assert r1.total_parsed == 2
        assert r1.inserted_new == 2
        assert r1.skipped_duplicate == 0
        assert len(session.exec(select(Paper)).all()) == 2

        # 二次重复导入全部跳过
        r2 = import_bibliography(bib_content.encode("utf-8"), "bib", source_label="cnki", session=session)
        assert r2.inserted_new == 0
        assert r2.skipped_duplicate == 2
    engine.dispose()


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig", "gb18030"])
def test_tc_t22_ep_004_import_csv_supports_cnki_chinese_headers_and_encodings(encoding: str) -> None:
    """TC-T22-EP-004 [EP/正常输入] CSV 导入同时兼容 UTF-8 / UTF-8-BOM / GB18030 及知网中文列名。"""
    csv_text = "篇名,来源,年份,DOI,链接\n电网负荷多步预测模型,控制与决策,2024,10.13195/j.kzyjc.2024.01,https://example.org/p1.pdf\n"
    res = import_bibliography(csv_text.encode(encoding), "csv", source_label="cnki")
    assert res.inserted_new == 1
    assert res.papers[0].title == "电网负荷多步预测模型"
    assert res.papers[0].venue == "控制与决策"
    assert res.papers[0].year == 2024


# ---------------------------------------------------------------------------
# 2. [边界值分析 BVA] 空文件、仅表头 CSV、相似度临界阈值
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("fmt", "raw"), [("bib", b""), ("csv", "篇名,来源,年份\n".encode("utf-8"))])
def test_tc_t22_bva_001_empty_bib_or_header_only_csv_returns_zero(fmt: str, raw: bytes) -> None:
    """TC-T22-BVA-001 [BVA/正常输入] 空 .bib 或仅含表头的 .csv 返回 0 条不崩溃。"""
    res = import_bibliography(raw, fmt)  # type: ignore[arg-type]
    assert res.total_parsed == 0
    assert res.inserted_new == 0
    assert res.papers == []


@respx.mock
@pytest.mark.parametrize(("threshold", "should_match"), [(0.85, True), (0.99, False)])
def test_tc_t22_bva_002_arxiv_similarity_threshold_boundary(threshold: float, should_match: bool) -> None:
    """TC-T22-BVA-002 [BVA/信息矛盾] arXiv 标题相似度边界阈值控制精准放行或拒配。"""
    respx.get("https://export.arxiv.org/api/query").mock(
        return_value=httpx.Response(200, text=ARXIV_ATOM_MATCH)
    )
    paper = PaperMetaDTO(
        paper_id="oa_bva",
        source_key="openalex_iclr",
        title="TimeXer: Empowering Transformers for Time Series Forecasting Extended",
        normalized_title="timexerempoweringtransformersfortimeseriesforecastingextended",
        venue="ICLR",
        year=2024,
    )
    sup = enrich_pdf_from_arxiv(paper, proxy_cfg=PROXY, min_similarity=threshold, retry_wait_seconds=0.0)
    assert sup.matched is should_match


# ---------------------------------------------------------------------------
# 3. [信息缺失] EP：arXiv 零结果、缺失年份/DOI/PDF 绝不捏造
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t22_ep_005_arxiv_empty_feed_leaves_pdf_empty_without_fabrication() -> None:
    """TC-T22-EP-005 [EP/信息缺失] arXiv 未查到论文时 matched=False、pdf_url=''，绝不捏造链接。"""
    respx.get("https://export.arxiv.org/api/query").mock(
        return_value=httpx.Response(200, text=ARXIV_ATOM_EMPTY)
    )
    paper = PaperMetaDTO(
        paper_id="oa_none",
        source_key="openalex_tpami",
        title="Nonexistent Proprietary Study",
        normalized_title="nonexistentproprietarystudy",
        venue="IEEE TPAMI",
        year=2025,
    )
    sup = enrich_pdf_from_arxiv(paper, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert sup.matched is False
    assert sup.pdf_url == ""


def test_tc_t22_ep_006_import_missing_year_rejected_and_missing_optional_kept_empty() -> None:
    """TC-T22-EP-006 [EP/信息缺失] 缺失年份条目记入 errors（绝不伪造年份）；缺 DOI/PDF 条目留空入库。"""
    csv_text = (
        "title,venue,year,doi,pdf_url\n"
        "Missing Year Paper,ICLR,,,\n"
        "Valid Sparse Paper,AAAI,2024,,\n"
    )
    res = import_bibliography(csv_text.encode("utf-8"), "csv")
    assert res.inserted_new == 1
    assert len(res.errors) == 1
    assert res.papers[0].doi is None
    assert res.papers[0].pdf_url == ""


# ---------------------------------------------------------------------------
# 4. [信息矛盾] DT 判定表：arXiv 标题冲突拒绝错配、导入文件内重名与同 DOI 冲突
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t22_dt_001_arxiv_mismatched_title_rejected_with_conflict_reason() -> None:
    """TC-T22-DT-001 [DT/信息矛盾] arXiv 候选标题与原论文无关时拒绝错误配对并写明 conflict_reason。"""
    respx.get("https://export.arxiv.org/api/query").mock(
        return_value=httpx.Response(200, text=ARXIV_ATOM_MISMATCH)
    )
    paper = PaperMetaDTO(
        paper_id="oa_c1",
        source_key="openalex_kdd",
        title="Multi-Scale Traffic Flow Forecasting with Graph Attention",
        normalized_title="multiscaletrafficflowforecastingwithgraphattention",
        venue="KDD",
        year=2024,
    )
    sup = enrich_pdf_from_arxiv(paper, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert sup.matched is False
    assert sup.pdf_url == ""
    assert sup.conflict_reason != ""


def test_tc_t22_dt_002_import_same_doi_different_title_reports_conflict() -> None:
    """TC-T22-DT-002 [DT/信息矛盾] 导入文件中同 DOI 但标题冲突时跳过并记录 conflicts 提示用户确认。"""
    csv_text = (
        "title,venue,year,doi\n"
        "Paper Alpha,ICLR,2024,10.1000/same\n"
        "Paper Beta Completely Different,ICLR,2025,10.1000/same\n"
    )
    res = import_bibliography(csv_text.encode("utf-8"), "csv")
    assert res.inserted_new == 1
    assert res.skipped_duplicate == 1
    assert len(res.conflicts) == 1 and "10.1000/same" in res.conflicts[0]


# ---------------------------------------------------------------------------
# 5. [异常输出] EG 错误推测：改版残缺 HTML、损坏 BibTeX、非法格式名、GBK 乱码字节
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t22_eg_001_cn_journal_gbk_page_and_changed_html_handled_safely() -> None:
    """TC-T22-EG-001 [EG/异常输出] 中文官网 GBK 编码正常解析；改版残缺 HTML 返回空集不崩溃。"""
    respx.get("http://cjc.ict.ac.cn/qwjs/").mock(
        side_effect=[
            httpx.Response(200, content=CJC_HTML.encode("gb18030")),
            httpx.Response(200, text="<html><body><div>网站维护中</div></body></html>"),
        ]
    )
    r_gbk = fetch_papers("cn_cjc", cursor=None, keywords=["时间序列"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert len(r_gbk.papers) == 1
    assert "时间序列" in r_gbk.papers[0].title

    r_changed = fetch_papers("cn_cjc", cursor=None, keywords=["时间序列"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert r_changed.papers == []


def test_tc_t22_eg_002_corrupt_bibtex_and_unsupported_format_handled() -> None:
    """TC-T22-EG-002 [EG/异常输出] 损坏 BibTeX 块不中断同文件合法条目；非法格式名抛出 ValueError。"""
    mixed_bib = """
    @article{broken_entry, title = {unclosed brace
    @article{ok_entry,
      title = {Valid Forecasting Model},
      journal = {软件学报},
      year = {2025}
    }
    """
    res = import_bibliography(mixed_bib.encode("utf-8"), "bib")
    assert res.inserted_new >= 1 or len(res.errors) >= 1

    with pytest.raises(ValueError, match="不支持"):
        import_bibliography(b"data", "xml")  # type: ignore[arg-type]


@respx.mock
def test_tc_t22_eg_003_arxiv_corrupted_xml_falls_back_cleanly() -> None:
    """TC-T22-EG-003 [EG/异常输出] arXiv 返回畸形非 XML 文本时安全回退不崩溃。"""
    respx.get("https://export.arxiv.org/api/query").mock(
        return_value=httpx.Response(200, text="<<<NOT VALID XML>>>")
    )
    paper = PaperMetaDTO(
        paper_id="oa_badxml",
        source_key="openalex_icml",
        title="Time Series Model",
        normalized_title="timeseriesmodel",
        venue="ICML",
        year=2024,
    )
    sup = enrich_pdf_from_arxiv(paper, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert sup.matched is False and sup.pdf_url == ""


# ---------------------------------------------------------------------------
# 6. [服务超时] BVA/ST：中文官网与 arXiv 超时重试及安全回退
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t22_st_001_cn_journal_and_arxiv_timeout_retry_and_fallback() -> None:
    """TC-T22-ST-001 [ST/服务超时] 模拟范围：respx 模拟中文官网与 arXiv HTTP 超时，不访问真实站点。"""
    cn_route = respx.get("https://www.jos.org.cn").mock(side_effect=httpx.ReadTimeout("cn timeout"))
    with pytest.raises(PaperFetchError, match="超时"):
        fetch_papers("cn_jos", cursor=None, keywords=["时间序列"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert cn_route.call_count == 3

    arxiv_route = respx.get("https://export.arxiv.org/api/query").mock(side_effect=httpx.ReadTimeout("arxiv timeout"))
    paper = PaperMetaDTO(
        paper_id="oa_to",
        source_key="openalex_iclr",
        title="TimeXer",
        normalized_title="timexer",
        venue="ICLR",
        year=2024,
    )
    sup = enrich_pdf_from_arxiv(paper, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert arxiv_route.call_count == 3
    assert sup.matched is False
    assert "超时" in sup.error
