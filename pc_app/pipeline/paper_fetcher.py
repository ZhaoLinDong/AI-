from __future__ import annotations

import csv
import difflib
import hashlib
import io
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal
from urllib.parse import urljoin

import bibtexparser
import httpx
from bs4 import BeautifulSoup
from pydantic import BaseModel, Field
from sqlmodel import Session, select
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_fixed

from pc_app.db import Paper, SyncCursor
from shared.config import HttpClientFactory, ProxyConfig
from shared.normalizer import normalize_name

_GITHUB_URL_RE = re.compile(r"https?://(?:www\.)?(?:github|gitlab)\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_OPENALEX_ALLOWED_TYPES = {"article", "conference-paper", "proceedings-article"}
_CROSSREF_ALLOWED_TYPES = {"proceedings-article", "journal-article", "book-chapter"}
_OPENREVIEW_REJECT_TOKENS = ("submitted", "withdrawn", "rejected", "desk rejected")


class PaperFetchError(RuntimeError):
    pass


class _RetryableUpstreamError(PaperFetchError):
    pass


@dataclass(frozen=True)
class SourceSpec:
    source_key: str
    venue: str
    source_name: str
    provider: Literal["openalex", "openreview", "crossref", "cjc", "jos"]
    source_type: Literal["api", "web_cn", "import"]
    channel: Literal["overseas", "domestic"]
    issn: str = ""
    venue_query: str = ""
    base_url: str = ""


SOURCE_REGISTRY: dict[str, SourceSpec] = {
    # 13 英文顶会
    "openalex_iclr": SourceSpec("openalex_iclr", "ICLR", "ICLR (OpenAlex)", "openalex", "api", "overseas", venue_query="International Conference on Learning Representations"),
    "openreview_iclr": SourceSpec("openreview_iclr", "ICLR", "ICLR (OpenReview)", "openreview", "api", "overseas", venue_query="ICLR.cc"),
    "openalex_icml": SourceSpec("openalex_icml", "ICML", "ICML (OpenAlex)", "openalex", "api", "overseas", venue_query="International Conference on Machine Learning"),
    "openreview_icml": SourceSpec("openreview_icml", "ICML", "ICML (OpenReview)", "openreview", "api", "overseas", venue_query="ICML.cc"),
    "openalex_neurips": SourceSpec("openalex_neurips", "NeurIPS", "NeurIPS (OpenAlex)", "openalex", "api", "overseas", venue_query="Neural Information Processing Systems"),
    "openreview_neurips": SourceSpec("openreview_neurips", "NeurIPS", "NeurIPS (OpenReview)", "openreview", "api", "overseas", venue_query="NeurIPS.cc"),
    "openalex_aaai": SourceSpec("openalex_aaai", "AAAI", "AAAI Conference on Artificial Intelligence", "openalex", "api", "overseas", venue_query="AAAI"),
    "openalex_cvpr": SourceSpec("openalex_cvpr", "CVPR", "IEEE/CVF CVPR", "openalex", "api", "overseas", venue_query="CVPR"),
    "crossref_eccv": SourceSpec("crossref_eccv", "ECCV", "Computer Vision – ECCV (CrossRef)", "crossref", "api", "overseas", venue_query="Computer Vision – ECCV"),
    "openalex_acl": SourceSpec("openalex_acl", "ACL", "ACL", "openalex", "api", "overseas", venue_query="Association for Computational Linguistics"),
    "openalex_emnlp": SourceSpec("openalex_emnlp", "EMNLP", "EMNLP", "openalex", "api", "overseas", venue_query="Empirical Methods in Natural Language Processing"),
    "openalex_ijcai": SourceSpec("openalex_ijcai", "IJCAI", "IJCAI", "openalex", "api", "overseas", venue_query="IJCAI"),
    "openalex_kdd": SourceSpec("openalex_kdd", "KDD", "ACM SIGKDD", "openalex", "api", "overseas", venue_query="KDD"),
    "openalex_www": SourceSpec("openalex_www", "WWW", "The ACM Web Conference", "openalex", "api", "overseas", venue_query="The Web Conference"),
    "openalex_sigmod": SourceSpec("openalex_sigmod", "SIGMOD", "ACM SIGMOD", "openalex", "api", "overseas", venue_query="SIGMOD"),
    "openalex_icde": SourceSpec("openalex_icde", "ICDE", "IEEE ICDE", "openalex", "api", "overseas", venue_query="ICDE"),
    # 3 英文顶刊
    "openalex_pvldb": SourceSpec("openalex_pvldb", "PVLDB", "PVLDB", "openalex", "api", "overseas", issn="2150-8097"),
    "openalex_tkde": SourceSpec("openalex_tkde", "IEEE TKDE", "IEEE TKDE", "openalex", "api", "overseas", issn="1041-4347"),
    "openalex_tpami": SourceSpec("openalex_tpami", "IEEE TPAMI", "IEEE TPAMI", "openalex", "api", "overseas", issn="0162-8828"),
    # 6 中文核心 / 国内顶刊
    "cn_cjc": SourceSpec("cn_cjc", "计算机学报", "计算机学报官网", "cjc", "web_cn", "domestic", issn="0254-4164", base_url="http://cjc.ict.ac.cn/qwjs/"),
    "cn_jos": SourceSpec("cn_jos", "软件学报", "软件学报官网", "jos", "web_cn", "domestic", issn="1000-9825", base_url="https://www.jos.org.cn"),
    "openalex_scis_cn": SourceSpec("openalex_scis_cn", "中国科学：信息科学", "中国科学：信息科学", "openalex", "api", "overseas", issn="1674-7267"),
    "openalex_scis_en": SourceSpec("openalex_scis_en", "Science China Information Sciences", "Science China Information Sciences", "openalex", "api", "overseas", issn="1674-733X"),
    "openalex_jas": SourceSpec("openalex_jas", "IEEE/CAA Journal of Automatica Sinica", "IEEE/CAA JAS", "openalex", "api", "overseas", issn="2329-9266"),
    "openalex_control_decision": SourceSpec("openalex_control_decision", "控制与决策", "控制与决策", "openalex", "api", "overseas", issn="1001-0920"),
}


class PaperMetaDTO(BaseModel):
    paper_id: str
    source_key: str
    title: str
    normalized_title: str
    venue: str
    year: int = Field(..., ge=1900, le=2100)
    doi: str | None = None
    pdf_url: str = ""
    repo_url: str = ""
    abstract: str = ""


class FetchPapersResult(BaseModel):
    source_key: str
    papers: list[PaperMetaDTO] = Field(default_factory=list)
    skipped_preprints: int = 0
    skipped_duplicates: int = 0
    conflicts: list[str] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)
    next_cursor: str | None = None


class ArxivSupplementResult(BaseModel):
    matched: bool
    pdf_url: str = ""
    matched_title: str = ""
    similarity: float = 0.0
    conflict_reason: str = ""
    error: str = ""


class ImportBibliographyResult(BaseModel):
    total_parsed: int
    inserted_new: int
    skipped_duplicate: int
    papers: list[PaperMetaDTO] = Field(default_factory=list)
    conflicts: list[str] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)


def _normalize_doi(raw: Any) -> str | None:
    if not raw or not isinstance(raw, str):
        return None
    cleaned = raw.strip()
    cleaned = re.sub(r"^https?://(?:dx\.)?doi\.org/", "", cleaned, flags=re.IGNORECASE)
    return cleaned.lower() or None


def _extract_repo_url(*texts: str) -> str:
    for text in texts:
        if not text:
            continue
        match = _GITHUB_URL_RE.search(text)
        if match:
            return match.group(0).rstrip(".,);]")
    return ""


def _reconstruct_abstract(inverted: Any) -> str:
    if not isinstance(inverted, dict):
        return ""
    pairs: list[tuple[int, str]] = []
    for word, positions in inverted.items():
        if isinstance(positions, list):
            for pos in positions:
                if isinstance(pos, int):
                    pairs.append((pos, str(word)))
    pairs.sort(key=lambda x: x[0])
    return " ".join(w for _, w in pairs)


def _make_paper_id(prefix: str, raw_key: str) -> str:
    clean = re.sub(r"[^A-Za-z0-9_.-]+", "_", raw_key.strip()).strip("_")
    if clean and len(f"{prefix}_{clean}") <= 64:
        return f"{prefix}_{clean}"
    digest = hashlib.sha1(raw_key.encode("utf-8")).hexdigest()[:16]
    return f"{prefix}_{digest}"


def _http_get_with_retry(
    client: httpx.Client,
    url: str,
    params: dict[str, Any] | None,
    *,
    retry_wait_seconds: float,
) -> httpx.Response:
    retrying = Retrying(
        stop=stop_after_attempt(3),
        wait=wait_fixed(retry_wait_seconds),
        retry=retry_if_exception_type((httpx.TimeoutException, _RetryableUpstreamError)),
        reraise=True,
    )
    try:
        for attempt in retrying:
            with attempt:
                resp = client.get(url, params=params)
                if resp.status_code in (429, 502, 503, 504):
                    raise _RetryableUpstreamError(f"上游学术接口限流或瞬时故障 HTTP {resp.status_code}")
                if resp.status_code >= 400:
                    raise PaperFetchError(f"上游学术接口错误 HTTP {resp.status_code}")
                return resp
    except httpx.TimeoutException as exc:
        raise PaperFetchError(f"上游学术接口请求超时: {exc}") from exc
    except _RetryableUpstreamError as exc:
        raise PaperFetchError(str(exc)) from exc
    raise PaperFetchError("上游学术接口请求失败")


def _parse_json(resp: httpx.Response) -> dict[str, Any]:
    try:
        payload = resp.json()
    except ValueError as exc:
        raise PaperFetchError(f"上游学术接口返回非 JSON 响应 (HTTP {resp.status_code})") from exc
    if not isinstance(payload, dict):
        raise PaperFetchError("上游学术接口 JSON 顶层非对象结构")
    return payload


def _parse_openalex(
    spec: SourceSpec,
    payload: dict[str, Any],
) -> tuple[list[PaperMetaDTO], int, list[str], str | None]:
    items = payload.get("results") or []
    next_cursor = (payload.get("meta") or {}).get("next_cursor")
    papers: list[PaperMetaDTO] = []
    skipped_preprints = 0
    errors: list[str] = []

    for idx, raw in enumerate(items):
        if not isinstance(raw, dict):
            errors.append(f"openalex[{idx}]: 非法记录类型")
            continue
        work_type = str(raw.get("type") or "").strip().lower()
        if work_type not in _OPENALEX_ALLOWED_TYPES:
            skipped_preprints += 1
            continue
        title = str(raw.get("title") or "").strip()
        year = raw.get("publication_year")
        if not title or not isinstance(year, int) or not (1900 <= year <= 2100):
            errors.append(f"openalex[{idx}]: 缺少合法标题或年份")
            continue

        oa = raw.get("best_oa_location") or {}
        primary = raw.get("primary_location") or {}
        pdf_url = str((oa.get("pdf_url") if isinstance(oa, dict) else None) or (primary.get("pdf_url") if isinstance(primary, dict) else None) or "").strip()
        abstract = _reconstruct_abstract(raw.get("abstract_inverted_index"))
        raw_id = str(raw.get("id") or title).rsplit("/", 1)[-1]
        papers.append(
            PaperMetaDTO(
                paper_id=_make_paper_id("oa", raw_id),
                source_key=spec.source_key,
                title=title,
                normalized_title=normalize_name(title),
                venue=spec.venue,
                year=year,
                doi=_normalize_doi(raw.get("doi")),
                pdf_url=pdf_url,
                repo_url=_extract_repo_url(abstract),
                abstract=abstract,
            )
        )
    return papers, skipped_preprints, errors, next_cursor


def _parse_openreview(
    spec: SourceSpec,
    payload: dict[str, Any],
) -> tuple[list[PaperMetaDTO], int, list[str], str | None]:
    notes = payload.get("notes") or []
    papers: list[PaperMetaDTO] = []
    skipped_preprints = 0
    errors: list[str] = []

    for idx, raw in enumerate(notes):
        if not isinstance(raw, dict):
            errors.append(f"openreview[{idx}]: 非法记录类型")
            continue
        content = raw.get("content") or {}
        if not isinstance(content, dict):
            errors.append(f"openreview[{idx}]: content 结构损坏")
            continue

        def _val(key: str) -> str:
            field = content.get(key)
            if isinstance(field, dict):
                return str(field.get("value") or "").strip()
            return str(field or "").strip()

        venue_val = _val("venue")
        if not venue_val or any(tok in venue_val.lower() for tok in _OPENREVIEW_REJECT_TOKENS):
            skipped_preprints += 1
            continue

        title = _val("title")
        if not title:
            errors.append(f"openreview[{idx}]: 缺少标题")
            continue

        year_match = re.search(r"\b(20\d{2}|19\d{2})\b", venue_val)
        if year_match:
            year = int(year_match.group(1))
        else:
            ts = raw.get("pdate") or raw.get("cdate")
            year = datetime.fromtimestamp(ts / 1000, tz=timezone.utc).year if isinstance(ts, (int, float)) else 2025

        note_id = str(raw.get("id") or title)
        pdf_field = _val("pdf")
        pdf_url = f"https://openreview.net/pdf?id={note_id}" if pdf_field else ""
        abstract = _val("abstract")

        papers.append(
            PaperMetaDTO(
                paper_id=_make_paper_id("or", note_id),
                source_key=spec.source_key,
                title=title,
                normalized_title=normalize_name(title),
                venue=spec.venue,
                year=year,
                doi=None,
                pdf_url=pdf_url,
                repo_url=_extract_repo_url(abstract),
                abstract=abstract,
            )
        )
    return papers, skipped_preprints, errors, None


def _parse_crossref(
    spec: SourceSpec,
    payload: dict[str, Any],
) -> tuple[list[PaperMetaDTO], int, list[str], str | None]:
    msg = payload.get("message") or {}
    items = msg.get("items") or []
    next_cursor = msg.get("next-cursor")
    papers: list[PaperMetaDTO] = []
    skipped_preprints = 0
    errors: list[str] = []

    for idx, raw in enumerate(items):
        if not isinstance(raw, dict):
            errors.append(f"crossref[{idx}]: 非法记录类型")
            continue
        item_type = str(raw.get("type") or "").strip().lower()
        if item_type not in _CROSSREF_ALLOWED_TYPES:
            skipped_preprints += 1
            continue
        titles = raw.get("title") or []
        title = str(titles[0]).strip() if isinstance(titles, list) and titles else ""
        published = raw.get("published") or raw.get("issued") or {}
        date_parts = (published.get("date-parts") or [[None]])[0]
        year = date_parts[0] if date_parts and isinstance(date_parts[0], int) else None
        if not title or year is None or not (1900 <= year <= 2100):
            errors.append(f"crossref[{idx}]: 缺少合法标题或年份")
            continue

        doi = _normalize_doi(raw.get("DOI"))
        pdf_url = ""
        for link in raw.get("link") or []:
            if isinstance(link, dict) and "pdf" in str(link.get("content-type", "")).lower():
                pdf_url = str(link.get("URL") or "").strip()
                break

        papers.append(
            PaperMetaDTO(
                paper_id=_make_paper_id("cr", doi or title),
                source_key=spec.source_key,
                title=title,
                normalized_title=normalize_name(title),
                venue=spec.venue,
                year=year,
                doi=doi,
                pdf_url=pdf_url,
                repo_url="",
                abstract="",
            )
        )
    return papers, skipped_preprints, errors, next_cursor


def _deduplicate_and_persist(
    spec: SourceSpec,
    candidates: list[PaperMetaDTO],
    next_cursor: str | None,
    session: Session | None,
) -> tuple[list[PaperMetaDTO], int, list[str]]:
    seen_titles: set[str] = set()
    seen_by_doi: dict[str, tuple[str, int]] = {}
    if session is not None:
        for existing in session.exec(select(Paper)).all():
            seen_titles.add(existing.normalized_title)
            if existing.doi:
                seen_by_doi[existing.doi.lower()] = (existing.normalized_title, existing.year)

    accepted: list[PaperMetaDTO] = []
    skipped_duplicates = 0
    conflicts: list[str] = []

    for paper in candidates:
        if paper.doi and paper.doi in seen_by_doi:
            prev_title, prev_year = seen_by_doi[paper.doi]
            if prev_title != paper.normalized_title or prev_year != paper.year:
                conflicts.append(
                    f"DOI 冲突 ({paper.doi}): 已有标题/年份 ({prev_title}, {prev_year}) vs 新记录 ({paper.normalized_title}, {paper.year})"
                )
            skipped_duplicates += 1
            continue
        if paper.normalized_title in seen_titles:
            skipped_duplicates += 1
            continue

        seen_titles.add(paper.normalized_title)
        if paper.doi:
            seen_by_doi[paper.doi] = (paper.normalized_title, paper.year)
        accepted.append(paper)

    if session is not None:
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        cursor_row = session.get(SyncCursor, spec.source_key)
        if cursor_row is None:
            cursor_row = SyncCursor(
                source_key=spec.source_key,
                source_name=spec.source_name,
                source_type=spec.source_type,
                last_cursor=next_cursor,
                last_run_at=now,
            )
            session.add(cursor_row)
        else:
            if next_cursor is not None:
                cursor_row.last_cursor = next_cursor
            cursor_row.last_run_at = now
        session.flush()

        for p in accepted:
            session.add(
                Paper(
                    paper_id=p.paper_id,
                    source_key=spec.source_key,
                    title=p.title,
                    normalized_title=p.normalized_title,
                    venue=p.venue,
                    year=p.year,
                    doi=p.doi,
                    pdf_url=p.pdf_url,
                    repo_url=p.repo_url,
                )
            )
        session.commit()

    return accepted, skipped_duplicates, conflicts


def fetch_papers(
    source_key: str,
    cursor: str | None,
    keywords: list[str],
    proxy_cfg: ProxyConfig | None,
    *,
    session: Session | None = None,
    retry_wait_seconds: float = 0.5,
) -> FetchPapersResult:
    if source_key not in SOURCE_REGISTRY:
        raise ValueError(f"未知学术源 source_key: {source_key}")
    cleaned_kw = [k.strip() for k in keywords if k.strip()]
    if not cleaned_kw:
        raise ValueError("keywords 不能为空，请至少提供一个检索关键词")

    spec = SOURCE_REGISTRY[source_key]
    if spec.channel == "overseas":
        ascii_kw = [k for k in cleaned_kw if k.isascii()]
        effective_kw = ascii_kw or cleaned_kw
    else:
        cn_kw = [k for k in cleaned_kw if not k.isascii()]
        effective_kw = cn_kw or cleaned_kw
    query_str = " OR ".join(effective_kw)
    client = HttpClientFactory.build_client(spec.channel, proxy_cfg=proxy_cfg if spec.channel == "overseas" else None)

    try:
        if spec.provider == "openalex":
            filters = ["type:article|conference-paper"]
            if spec.issn:
                filters.append(f"primary_location.source.issn:{spec.issn}")
            base_params: dict[str, Any] = {
                "search": query_str,
                "filter": ",".join(filters),
                "per-page": 50,
            }
            page_mode_num: int | None = None
            if cursor and cursor.startswith("page:"):
                try:
                    page_mode_num = max(1, int(cursor.split(":", 1)[1]))
                except ValueError:
                    page_mode_num = 1
                params = {**base_params, "page": page_mode_num}
            else:
                params = {**base_params, "cursor": cursor or "*"}

            try:
                resp = _http_get_with_retry(client, "https://api.openalex.org/works", params, retry_wait_seconds=retry_wait_seconds)
            except PaperFetchError as exc:
                if "HTTP 401" in str(exc) and page_mode_num is None and cursor and cursor != "*":
                    # OpenAlex 免费层不允许无 api_key 时用 cursor 翻页，自动降级为免费 page=2 翻页
                    page_mode_num = 2
                    resp = _http_get_with_retry(
                        client,
                        "https://api.openalex.org/works",
                        {**base_params, "page": page_mode_num},
                        retry_wait_seconds=retry_wait_seconds,
                    )
                else:
                    raise

            candidates, skipped_pre, errors, next_cursor = _parse_openalex(spec, _parse_json(resp))
            if page_mode_num is not None:
                next_cursor = f"page:{page_mode_num + 1}" if candidates else None
        elif spec.provider == "openreview":
            params = {"invitation": f"{spec.venue_query}/-/Submission", "content.title": query_str}
            resp = _http_get_with_retry(client, "https://api2.openreview.net/notes", params, retry_wait_seconds=retry_wait_seconds)
            candidates, skipped_pre, errors, next_cursor = _parse_openreview(spec, _parse_json(resp))
        elif spec.provider == "crossref":
            params = {
                "query": f"{spec.venue_query} {query_str}",
                "filter": "type:proceedings-article",
                "cursor": cursor or "*",
                "rows": 50,
            }
            resp = _http_get_with_retry(client, "https://api.crossref.org/works", params, retry_wait_seconds=retry_wait_seconds)
            candidates, skipped_pre, errors, next_cursor = _parse_crossref(spec, _parse_json(resp))
        elif spec.provider in ("cjc", "jos"):
            resp = _http_get_with_retry(client, spec.base_url, {"q": query_str}, retry_wait_seconds=retry_wait_seconds)
            candidates, skipped_pre, errors, next_cursor = _parse_cn_journal_html(spec, resp.content)
        else:
            raise ValueError(f"暂未实现该学术源拉取器: {spec.provider}")
    finally:
        client.close()

    accepted, skipped_dups, conflicts = _deduplicate_and_persist(spec, candidates, next_cursor, session)
    return FetchPapersResult(
        source_key=source_key,
        papers=accepted,
        skipped_preprints=skipped_pre,
        skipped_duplicates=skipped_dups,
        conflicts=conflicts,
        errors=errors,
        next_cursor=next_cursor,
    )


def _decode_bytes(raw: bytes) -> str:
    for enc in ("utf-8-sig", "gb18030"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def _parse_cn_journal_html(
    spec: SourceSpec,
    html_bytes: bytes,
) -> tuple[list[PaperMetaDTO], int, list[str], str | None]:
    soup = BeautifulSoup(_decode_bytes(html_bytes), "lxml")
    selectors = (
        ("div.article-item", ".article-title", ".article-year", ".article-abstract", "a.pdf-link")
        if spec.provider == "cjc"
        else ("article.paper-entry", ".paper-title", ".paper-year", ".paper-abstract", "a.pdf-download")
    )
    item_sel, title_sel, year_sel, abs_sel, pdf_sel = selectors
    papers: list[PaperMetaDTO] = []
    errors: list[str] = []

    for idx, node in enumerate(soup.select(item_sel)):
        title_el = node.select_one(title_sel)
        title = title_el.get_text(strip=True) if title_el else ""
        year_el = node.select_one(year_sel)
        year_match = re.search(r"(19|20)\d{2}", year_el.get_text(strip=True) if year_el else "")
        if not title or not year_match:
            errors.append(f"{spec.provider}[{idx}]: 缺少合法中文标题或年份")
            continue

        year = int(year_match.group(0))
        abs_el = node.select_one(abs_sel)
        abstract = abs_el.get_text(strip=True) if abs_el else ""
        pdf_el = node.select_one(pdf_sel)
        href = str(pdf_el.get("href") or "").strip() if pdf_el else ""
        pdf_url = urljoin(spec.base_url, href) if href else ""

        papers.append(
            PaperMetaDTO(
                paper_id=_make_paper_id(spec.provider, f"{year}_{title}"),
                source_key=spec.source_key,
                title=title,
                normalized_title=normalize_name(title),
                venue=spec.venue,
                year=year,
                doi=None,
                pdf_url=pdf_url,
                repo_url=_extract_repo_url(abstract),
                abstract=abstract,
            )
        )
    return papers, 0, errors, None


def enrich_pdf_from_arxiv(
    paper: PaperMetaDTO,
    proxy_cfg: ProxyConfig | None,
    *,
    min_similarity: float = 0.85,
    retry_wait_seconds: float = 0.5,
) -> ArxivSupplementResult:
    client = HttpClientFactory.build_client("overseas", proxy_cfg=proxy_cfg)
    try:
        resp = _http_get_with_retry(
            client,
            "https://export.arxiv.org/api/query",
            {"search_query": f'ti:"{paper.title}"', "max_results": 3},
            retry_wait_seconds=retry_wait_seconds,
        )
    except PaperFetchError as exc:
        return ArxivSupplementResult(matched=False, error=str(exc))
    finally:
        client.close()

    try:
        soup = BeautifulSoup(resp.text, "xml")
        entries = soup.find_all("entry")
    except Exception as exc:
        return ArxivSupplementResult(matched=False, error=f"arXiv XML 解析失败: {exc}")

    if not entries:
        return ArxivSupplementResult(matched=False)

    best_sim = 0.0
    best_title = ""
    best_pdf = ""
    for entry in entries:
        title_tag = entry.find("title")
        cand_title = " ".join(title_tag.get_text().split()) if title_tag else ""
        if not cand_title:
            continue
        sim = difflib.SequenceMatcher(None, paper.normalized_title, normalize_name(cand_title)).ratio()
        if sim > best_sim:
            best_sim = sim
            best_title = cand_title
            pdf_link = entry.find("link", attrs={"title": "pdf"}) or entry.find("link", attrs={"type": "application/pdf"})
            best_pdf = str(pdf_link.get("href") or "").strip() if pdf_link else ""

    if best_sim >= min_similarity and best_pdf:
        return ArxivSupplementResult(matched=True, pdf_url=best_pdf, matched_title=best_title, similarity=best_sim)

    reason = (
        f"arXiv 候选标题与原论文相似度不足 ({best_sim:.2f} < {min_similarity:.2f}): {best_title}"
        if best_title
        else "arXiv 候选条目缺少有效 PDF 链接"
    )
    return ArxivSupplementResult(
        matched=False,
        matched_title=best_title,
        similarity=best_sim,
        conflict_reason=reason,
    )


def _extract_year(raw: Any) -> int | None:
    match = re.search(r"\b(19\d{2}|20\d{2}|2100)\b", str(raw or ""))
    return int(match.group(1)) if match else None


def import_bibliography(
    file_bytes: bytes,
    fmt: Literal["bib", "csv"],
    *,
    source_label: str = "cnki",
    session: Session | None = None,
) -> ImportBibliographyResult:
    fmt_low = fmt.strip().lower()
    if fmt_low not in ("bib", "csv"):
        raise ValueError(f"不支持的文献导入格式: {fmt}（仅支持 bib / csv）")

    text = _decode_bytes(file_bytes).strip()
    source_key = f"import_{source_label.strip().lower() or 'local'}"
    spec = SourceSpec(source_key, source_label.upper(), f"本地导入 ({source_label})", "openalex", "import", "domestic")

    candidates: list[PaperMetaDTO] = []
    errors: list[str] = []

    if fmt_low == "bib" and text:
        library = bibtexparser.parse_string(text)
        for bad in library.failed_blocks:
            errors.append(f"bib 解析失败块: {str(bad.error)[:120]}")
        for idx, entry in enumerate(library.entries):
            fields = {f.key.lower(): str(f.value).strip() for f in entry.fields}
            title = fields.get("title", "").strip("{}").strip()
            year = _extract_year(fields.get("year"))
            if not title or year is None:
                errors.append(f"bib[{idx}]: 缺少合法标题或年份")
                continue
            venue = (fields.get("journal") or fields.get("booktitle") or source_label.upper()).strip("{}")
            url_val = fields.get("pdf_url") or fields.get("url") or ""
            candidates.append(
                PaperMetaDTO(
                    paper_id=_make_paper_id("bib", entry.key or title),
                    source_key=source_key,
                    title=title,
                    normalized_title=normalize_name(title),
                    venue=venue,
                    year=year,
                    doi=_normalize_doi(fields.get("doi")),
                    pdf_url=url_val,
                    repo_url=_extract_repo_url(url_val, fields.get("abstract", "")),
                    abstract=fields.get("abstract", ""),
                )
            )
    elif fmt_low == "csv" and text:
        reader = csv.DictReader(io.StringIO(text))
        for idx, raw_row in enumerate(reader):
            row = {str(k or "").strip().lower(): str(v or "").strip() for k, v in raw_row.items()}
            title = row.get("title") or row.get("篇名") or row.get("题名") or ""
            year = _extract_year(row.get("year") or row.get("年份") or row.get("年"))
            if not title or year is None:
                errors.append(f"csv[{idx}]: 缺少合法标题或年份")
                continue
            venue = row.get("venue") or row.get("journal") or row.get("来源") or row.get("期刊") or source_label.upper()
            doi = _normalize_doi(row.get("doi"))
            pdf_url = row.get("pdf_url") or row.get("url") or row.get("链接") or ""
            candidates.append(
                PaperMetaDTO(
                    paper_id=_make_paper_id("csv", doi or f"{year}_{title}"),
                    source_key=source_key,
                    title=title,
                    normalized_title=normalize_name(title),
                    venue=venue,
                    year=year,
                    doi=doi,
                    pdf_url=pdf_url,
                    repo_url=_extract_repo_url(pdf_url),
                )
            )

    accepted, skipped_dups, conflicts = _deduplicate_and_persist(spec, candidates, None, session)
    return ImportBibliographyResult(
        total_parsed=len(candidates),
        inserted_new=len(accepted),
        skipped_duplicate=skipped_dups,
        papers=accepted,
        conflicts=conflicts,
        errors=errors,
    )
