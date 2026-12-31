"""T2.1 英文学术库拉取器与预印本硬过滤测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（10-30 条）+ 预印本过滤与去重数据质量加成（→ 目标 28+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import httpx
import pytest
import respx
from sqlmodel import Session, select

from pc_app.db import Paper, SyncCursor, create_db_engine, init_db
from pc_app.pipeline.paper_fetcher import (
    SOURCE_REGISTRY,
    PaperFetchError,
    fetch_papers,
)
from shared.config import ProxyConfig

PROXY = ProxyConfig(scheme="http", host="127.0.0.1", port=7890, enabled=True)


def _openalex_work(
    work_id: str = "https://openalex.org/W1001",
    title: str = "TimeXer: Empowering Transformers for Time Series Forecasting",
    work_type: str = "conference-paper",
    year: int = 2024,
    doi: str | None = "https://doi.org/10.48550/arXiv.2402.19072",
    pdf_url: str | None = "https://arxiv.org/pdf/2402.19072.pdf",
) -> dict[str, object]:
    return {
        "id": work_id,
        "title": title,
        "type": work_type,
        "publication_year": year,
        "doi": doi,
        "best_oa_location": {"pdf_url": pdf_url} if pdf_url else None,
        "abstract_inverted_index": {"Time": [0], "series": [1], "https://github.com/thuml/TimeXer": [2]},
    }


def _openreview_note(
    note_id: str = "abc123",
    title: str = "PatchTST: A Time Series is Worth 64 Words",
    venue: str = "ICLR 2023 poster",
    year: int = 2023,
    pdf: str | None = "/pdf/abc123.pdf",
) -> dict[str, object]:
    content: dict[str, object] = {
        "title": {"value": title},
        "venue": {"value": venue},
        "abstract": {"value": "Code at https://github.com/yuqinie98/PatchTST"},
    }
    if pdf is not None:
        content["pdf"] = {"value": pdf}
    return {"id": note_id, "cdate": 1700000000000, "pdate": 1700000000000, "content": content}


def _crossref_item(
    doi: str = "10.1007/978-3-031-19775-8_1",
    title: str = "Spatio-Temporal Forecasting on ECCV",
    item_type: str = "proceedings-article",
    year: int = 2024,
    link_url: str | None = "https://link.springer.com/content/pdf/10.1007/eccv1.pdf",
) -> dict[str, object]:
    item: dict[str, object] = {
        "DOI": doi,
        "title": [title],
        "type": item_type,
        "published": {"date-parts": [[year, 10, 1]]},
    }
    if link_url is not None:
        item["link"] = [{"URL": link_url, "content-type": "application/pdf"}]
    return item


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：22 个计划源注册完整 + OpenAlex / OpenReview / CrossRef 拉取落库
# ---------------------------------------------------------------------------


def test_tc_t21_ep_001_source_registry_covers_all_22_planned_venues() -> None:
    """TC-T21-EP-001 [EP/正常输入] 校验注册表完整覆盖 PRD 附录 A 的 13 顶会 + 3 顶刊 + 6 国内期刊。"""
    venues = {spec.venue for spec in SOURCE_REGISTRY.values()}
    expected_venues = {
        "ICLR", "ICML", "NeurIPS", "AAAI", "CVPR", "ECCV", "ACL", "EMNLP",
        "IJCAI", "KDD", "WWW", "SIGMOD", "ICDE",
        "PVLDB", "IEEE TKDE", "IEEE TPAMI",
        "计算机学报", "软件学报", "中国科学：信息科学",
        "Science China Information Sciences",
        "IEEE/CAA Journal of Automatica Sinica", "控制与决策",
    }
    assert expected_venues.issubset(venues)


@respx.mock
def test_tc_t21_ep_002_openalex_fetch_persists_papers_and_advances_cursor() -> None:
    """TC-T21-EP-002 [EP/正常输入] OpenAlex 拉取正式录用论文、落库 PAPERS 并推进 SYNC_CURSORS 游标。"""
    route = respx.get("https://api.openalex.org/works").mock(
        return_value=httpx.Response(
            200,
            json={
                "meta": {"next_cursor": "cursor_page_2"},
                "results": [_openalex_work()],
            },
        )
    )

    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    with Session(engine) as session:
        res = fetch_papers("openalex_iclr", cursor="*", keywords=["time series forecasting"], proxy_cfg=PROXY, session=session, retry_wait_seconds=0.0)
        assert len(res.papers) == 1
        assert res.papers[0].venue == "ICLR"
        assert res.papers[0].repo_url == "https://github.com/thuml/TimeXer"
        assert res.next_cursor == "cursor_page_2"
        assert "preprint" not in str(route.calls[0].request.url).lower()

        saved_cursor = session.get(SyncCursor, "openalex_iclr")
        assert saved_cursor is not None and saved_cursor.last_cursor == "cursor_page_2"
        assert len(session.exec(select(Paper)).all()) == 1
    engine.dispose()


@respx.mock
@pytest.mark.parametrize("source_key", ["openreview_iclr", "openreview_icml", "openreview_neurips"])
def test_tc_t21_ep_003_openreview_v2_fetch_accepted_papers(source_key: str) -> None:
    """TC-T21-EP-003 [EP/正常输入] OpenReview v2 拉取 ICLR/ICML/NeurIPS 官方录用论文与 PDF 链接。"""
    respx.get("https://api2.openreview.net/notes").mock(
        return_value=httpx.Response(200, json={"notes": [_openreview_note()]})
    )
    res = fetch_papers(source_key, cursor=None, keywords=["time series"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert len(res.papers) == 1
    assert res.papers[0].pdf_url == "https://openreview.net/pdf?id=abc123"
    assert res.papers[0].repo_url == "https://github.com/yuqinie98/PatchTST"


@respx.mock
def test_tc_t21_ep_004_crossref_eccv_fetch_proceedings_article() -> None:
    """TC-T21-EP-004 [EP/正常输入] CrossRef 拉取 Springer LNCS ECCV 正式会议论文与游标。"""
    respx.get("https://api.crossref.org/works").mock(
        return_value=httpx.Response(
            200,
            json={"message": {"next-cursor": "cr_next_1", "items": [_crossref_item()]}},
        )
    )
    res = fetch_papers("crossref_eccv", cursor="*", keywords=["time series"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert len(res.papers) == 1
    assert res.papers[0].venue == "ECCV"
    assert res.papers[0].doi == "10.1007/978-3-031-19775-8_1"
    assert res.next_cursor == "cr_next_1"


# ---------------------------------------------------------------------------
# 2. [边界值分析 BVA] 空结果集、单条、多页游标、缺失关键词/未知源边界
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t21_bva_001_empty_results_list_handled_cleanly() -> None:
    """TC-T21-BVA-001 [BVA/正常输入] 上游返回 0 条结果时返回空列表且不崩溃。"""
    respx.get("https://api.openalex.org/works").mock(
        return_value=httpx.Response(200, json={"meta": {"next_cursor": None}, "results": []})
    )
    res = fetch_papers("openalex_pvldb", cursor=None, keywords=["time series"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert res.papers == []
    assert res.next_cursor is None


@pytest.mark.parametrize(("source_key", "keywords"), [("unknown_venue", ["ts"]), ("openalex_iclr", [])])
def test_tc_t21_bva_002_invalid_source_or_empty_keywords_rejected(source_key: str, keywords: list[str]) -> None:
    """TC-T21-BVA-002 [BVA/信息缺失] 未知学术源或空关键词列表直接报错拒绝，绝不瞎猜查询。"""
    with pytest.raises(ValueError):
        fetch_papers(source_key, cursor=None, keywords=keywords, proxy_cfg=PROXY, retry_wait_seconds=0.0)


# ---------------------------------------------------------------------------
# 3. [信息缺失] EP：缺失 DOI / PDF / 摘要 / 仓库时原样保留空值不编造
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t21_ep_005_missing_doi_pdf_and_abstract_never_fabricated() -> None:
    """TC-T21-EP-005 [EP/信息缺失] 上游缺失 doi/pdf_url/abstract 时如实留 None/空串，严禁编造链接。"""
    work_sparse = {
        "id": "https://openalex.org/W2002",
        "title": "Minimal Metadata Paper",
        "type": "article",
        "publication_year": 2025,
        "doi": None,
        "best_oa_location": None,
        "abstract_inverted_index": None,
    }
    respx.get("https://api.openalex.org/works").mock(
        return_value=httpx.Response(200, json={"meta": {"next_cursor": None}, "results": [work_sparse]})
    )
    res = fetch_papers("openalex_tkde", cursor=None, keywords=["time series"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert len(res.papers) == 1
    p = res.papers[0]
    assert p.doi is None
    assert p.pdf_url == ""
    assert p.repo_url == ""
    assert p.abstract == ""


@respx.mock
def test_tc_t21_ep_006_openreview_missing_pdf_field_leaves_empty_string() -> None:
    """TC-T21-EP-006 [EP/信息缺失] OpenReview 笔记缺失 pdf 字段时 pdf_url 必须为空串而非硬拼假链。"""
    respx.get("https://api2.openreview.net/notes").mock(
        return_value=httpx.Response(200, json={"notes": [_openreview_note(pdf=None)]})
    )
    res = fetch_papers("openreview_iclr", cursor=None, keywords=["time series"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert len(res.papers) == 1
    assert res.papers[0].pdf_url == ""


# ---------------------------------------------------------------------------
# 4. [信息矛盾] DT 判定表：预印本 100% 硬过滤、重复标题去重、同 DOI 标题/年份冲突报告
# ---------------------------------------------------------------------------


@respx.mock
@pytest.mark.parametrize(
    ("work_type", "should_keep"),
    [
        ("article", True),
        ("conference-paper", True),
        ("proceedings-article", True),
        ("preprint", False),
        ("posted-content", False),
        ("working-paper", False),
    ],
)
def test_tc_t21_dt_001_openalex_preprint_hard_filter_decision_table(work_type: str, should_keep: bool) -> None:
    """TC-T21-DT-001 [DT/信息矛盾] OpenAlex 文献类型判定表：正式录用保留，预印本 100% 硬剔除。"""
    respx.get("https://api.openalex.org/works").mock(
        return_value=httpx.Response(200, json={"meta": {}, "results": [_openalex_work(work_type=work_type)]})
    )
    res = fetch_papers("openalex_kdd", cursor=None, keywords=["time series"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert (len(res.papers) == 1) is should_keep
    assert res.skipped_preprints == (0 if should_keep else 1)


@respx.mock
@pytest.mark.parametrize(
    ("venue_str", "should_keep"),
    [
        ("ICLR 2025 oral", True),
        ("NeurIPS 2024 spotlight", True),
        ("Submitted to ICLR 2025", False),
        ("ICLR 2025 Conference Withdrawn Submission", False),
        ("ICML 2024 Rejected", False),
        ("", False),
    ],
)
def test_tc_t21_dt_002_openreview_acceptance_status_decision_table(venue_str: str, should_keep: bool) -> None:
    """TC-T21-DT-002 [DT/信息矛盾] OpenReview 录用态判定表：仅留正式录用，拒稿/撤稿/仅投稿 100% 剔除。"""
    respx.get("https://api2.openreview.net/notes").mock(
        return_value=httpx.Response(200, json={"notes": [_openreview_note(venue=venue_str)]})
    )
    res = fetch_papers("openreview_neurips", cursor=None, keywords=["time series"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert (len(res.papers) == 1) is should_keep
    assert res.skipped_preprints == (0 if should_keep else 1)


@respx.mock
def test_tc_t21_dt_003_crossref_preprint_filtered_and_doi_title_conflict_reported() -> None:
    """TC-T21-DT-003 [DT/信息矛盾] CrossRef 剔除 posted-content 预印本；同 DOI 不同标题/重复标题准确去重并记冲突。"""
    respx.get("https://api.crossref.org/works").mock(
        return_value=httpx.Response(
            200,
            json={
                "message": {
                    "items": [
                        _crossref_item(doi="10.1/pre1", title="Preprint Paper", item_type="posted-content"),
                        _crossref_item(doi="10.1/dup1", title="Informer: Long Sequence", year=2024),
                        _crossref_item(doi="10.1/dup1", title="Completely Different Title", year=2025),  # 同 DOI 标题/年份冲突
                        _crossref_item(doi="10.1/other2", title="Informer - Long Sequence!", year=2024),  # 归一化同标题重复
                    ]
                }
            },
        )
    )
    res = fetch_papers("crossref_eccv", cursor=None, keywords=["time series"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert len(res.papers) == 1
    assert res.skipped_preprints == 1
    assert res.skipped_duplicates == 2
    assert len(res.conflicts) == 1 and "10.1/dup1" in res.conflicts[0]


@respx.mock
def test_tc_t21_st_001_db_dedup_skips_already_stored_papers() -> None:
    """TC-T21-ST-001 [ST/信息矛盾] 二次增量拉取命中数据库已有论文时 100% 跳过不重复入库。"""
    respx.get("https://api.openalex.org/works").mock(
        return_value=httpx.Response(200, json={"meta": {"next_cursor": "c2"}, "results": [_openalex_work()]})
    )
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    with Session(engine) as session:
        r1 = fetch_papers("openalex_iclr", cursor="*", keywords=["time series"], proxy_cfg=PROXY, session=session, retry_wait_seconds=0.0)
        r2 = fetch_papers("openalex_iclr", cursor="c2", keywords=["time series"], proxy_cfg=PROXY, session=session, retry_wait_seconds=0.0)
        assert len(r1.papers) == 1
        assert len(r2.papers) == 0 and r2.skipped_duplicates == 1
        assert len(session.exec(select(Paper)).all()) == 1
    engine.dispose()


# ---------------------------------------------------------------------------
# 5. [异常输出] EG 错误推测：单条畸形记录不中断整批；HTML 限流页报错
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t21_eg_001_single_corrupt_record_skipped_without_aborting_batch() -> None:
    """TC-T21-EG-001 [EG/异常输出] 单条坏数据（缺标题/非法年份/非对象）记入 errors 且不中断同批合法论文。"""
    respx.get("https://api.openalex.org/works").mock(
        return_value=httpx.Response(
            200,
            json={
                "meta": {"next_cursor": "c_ok"},
                "results": [
                    "not-a-dict",
                    {"id": "W_BAD", "title": "", "type": "article", "publication_year": "invalid"},
                    _openalex_work(work_id="https://openalex.org/W_GOOD", title="Valid Time Series Paper"),
                ],
            },
        )
    )
    res = fetch_papers("openalex_aaai", cursor="*", keywords=["time series"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert len(res.papers) == 1
    assert res.papers[0].title == "Valid Time Series Paper"
    assert len(res.errors) == 2


@respx.mock
def test_tc_t21_eg_002_html_rate_limit_page_intercepted_as_fetch_error() -> None:
    """TC-T21-EG-002 [EG/异常输出] 上游返回非 JSON HTML 限流页时拦截并抛出 PaperFetchError。"""
    respx.get("https://api.openalex.org/works").mock(
        return_value=httpx.Response(200, text="<html><body>Too Many Requests</body></html>")
    )
    with pytest.raises(PaperFetchError, match="JSON"):
        fetch_papers("openalex_iclr", cursor=None, keywords=["time series"], proxy_cfg=PROXY, retry_wait_seconds=0.0)


# ---------------------------------------------------------------------------
# 6. [服务超时] BVA/ST：ReadTimeout / 429 / 503 重试恢复与失败绝不推进游标
# ---------------------------------------------------------------------------


@respx.mock
@pytest.mark.parametrize(
    "transient_errors",
    [
        [httpx.ReadTimeout("t1"), httpx.Response(429, text="rate limited")],
        [httpx.Response(503, text="service unavailable")],
    ],
)
def test_tc_t21_bva_003_timeout_and_429_503_recover_within_3_retries(transient_errors: list[object]) -> None:
    """TC-T21-BVA-003 [BVA/服务超时] 模拟范围：respx 模拟 OpenAlex HTTP 超时与 429/503，不访问真实公网。"""
    ok = httpx.Response(200, json={"meta": {"next_cursor": "c_ok"}, "results": [_openalex_work()]})
    route = respx.get("https://api.openalex.org/works").mock(side_effect=[*transient_errors, ok])
    res = fetch_papers("openalex_iclr", cursor="*", keywords=["time series"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert len(res.papers) == 1
    assert route.call_count == len(transient_errors) + 1


@respx.mock
def test_tc_t21_st_002_persistent_timeout_never_advances_db_cursor() -> None:
    """TC-T21-ST-002 [ST/服务超时] 模拟范围：respx 模拟 OpenAlex 连续 3 次 ReadTimeout，验证游标绝不推进。"""
    route = respx.get("https://api.openalex.org/works").mock(side_effect=httpx.ReadTimeout("timeout"))
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    with Session(engine) as session:
        session.add(SyncCursor(source_key="openalex_iclr", source_name="ICLR", source_type="api", last_cursor="old_cursor"))
        session.commit()

        with pytest.raises(PaperFetchError, match="超时"):
            fetch_papers("openalex_iclr", cursor="old_cursor", keywords=["time series"], proxy_cfg=PROXY, session=session, retry_wait_seconds=0.0)

        assert route.call_count == 3
        assert session.get(SyncCursor, "openalex_iclr").last_cursor == "old_cursor"
    engine.dispose()


@respx.mock
def test_tc_t21_st_003_openalex_401_cursor_auto_falls_back_to_free_page_paging() -> None:
    """TC-T21-ST-003 [ST/免费层降级] OpenAlex 无 api_key 用 cursor 翻页返回 401 时，自动降级为免费 page=2 翻页并推进 page:3。"""
    route = respx.get("https://api.openalex.org/works").mock(
        side_effect=[
            httpx.Response(401, json={"error": "API key required for cursor paging"}),
            httpx.Response(200, json={"meta": {"next_cursor": None}, "results": [_openalex_work()]}),
        ]
    )
    res = fetch_papers("openalex_iclr", cursor="saved_base64_cursor", keywords=["time series"], proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert route.call_count == 2
    assert "page=2" in str(route.calls[1].request.url)
    assert len(res.papers) == 1
    assert res.next_cursor == "page:3"
