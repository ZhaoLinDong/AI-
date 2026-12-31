from __future__ import annotations

import hashlib
import re
from pathlib import Path
from typing import Literal

import httpx
import pymupdf
import pymupdf4llm
from langchain_text_splitters import MarkdownHeaderTextSplitter
from pydantic import BaseModel, Field
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_fixed

from pc_app.pipeline.paper_fetcher import SOURCE_REGISTRY, PaperMetaDTO
from shared.config import HttpClientFactory, ProxyConfig

MIN_VALID_PDF_BYTES = 10_240
_PDF_MAGIC = b"%PDF-"


class InvalidPdfError(ValueError):
    pass


class PdfDownloadError(RuntimeError):
    pass


class _RetryableDownloadError(PdfDownloadError):
    pass


class EmbeddedLink(BaseModel):
    anchor_text: str = ""
    uri: str
    page_num: int


class VerifiedPdfResult(BaseModel):
    pdf_path: Path
    file_size: int
    sha256: str


class ParsedPdfResult(BaseModel):
    markdown: str
    char_count: int
    page_count: int
    is_readable: bool
    embedded_links: list[EmbeddedLink] = Field(default_factory=list)


class SectionBundleDTO(BaseModel):
    paper_id: str
    paper_title: str
    venue: str
    year: int
    repo_url: str = ""
    extraction_mode: Literal["header_whitelist", "keyword_window", "unreadable_scanned", "no_dataset_signal"]
    matched_headings: list[str] = Field(default_factory=list)
    embedded_links: list[EmbeddedLink] = Field(default_factory=list)
    sections_md: str = ""
    char_count: int = 0
    is_readable: bool = True


_CTRL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_HIGH_PRIORITY_HEADING_RE = re.compile(r"(dataset|datasets|benchmark|appendix|数据集|基准|附录|数据说明)", re.IGNORECASE)
_WHITELIST_HEADING_RE = re.compile(
    r"(dataset|datasets|experiment|experimental|benchmark|benchmarks|appendix|implementation|data\b|数据集|实验|基准|附录|数据说明)",
    re.IGNORECASE,
)
_WINDOW_KEYWORD_RE = re.compile(
    r"(dataset|datasets|benchmark|数据集|实验数据|github\.com/|drive\.google\.com|huggingface\.co/datasets)",
    re.IGNORECASE,
)


def verify_pdf_file(pdf_path: Path, *, min_bytes: int = MIN_VALID_PDF_BYTES) -> VerifiedPdfResult:
    if not pdf_path.is_file():
        raise InvalidPdfError(f"PDF 文件不存在: {pdf_path}")

    raw = pdf_path.read_bytes()
    if not raw.startswith(_PDF_MAGIC):
        raise InvalidPdfError("文件缺少 %PDF- 头部标识，疑似 HTML 错误页或非 PDF 文件")
    if len(raw) < min_bytes:
        raise InvalidPdfError(f"PDF 文件体积过小 ({len(raw)}B < {min_bytes}B)，疑似截断文件")

    try:
        doc = pymupdf.open(str(pdf_path))
    except Exception as exc:
        raise InvalidPdfError(f"PDF 文件结构损坏无法解析: {exc}") from exc

    try:
        if doc.needs_pass:
            raise InvalidPdfError("PDF 文件已加密且需要密码，无法解析")
        if doc.page_count < 1:
            raise InvalidPdfError("PDF 文件不包含任何有效页面")
    finally:
        doc.close()

    return VerifiedPdfResult(
        pdf_path=pdf_path,
        file_size=len(raw),
        sha256=hashlib.sha256(raw).hexdigest(),
    )


def _select_channel(paper: PaperMetaDTO) -> Literal["overseas", "domestic"]:
    spec = SOURCE_REGISTRY.get(paper.source_key)
    if spec is not None and spec.channel == "domestic":
        return "domestic"
    return "overseas"


def download_and_verify_pdf(
    paper: PaperMetaDTO,
    raw_dir: Path,
    proxy_cfg: ProxyConfig | None,
    *,
    min_bytes: int = MIN_VALID_PDF_BYTES,
    retry_wait_seconds: float = 0.5,
) -> VerifiedPdfResult:
    url = paper.pdf_url.strip()
    if not url:
        raise InvalidPdfError(f"论文 {paper.paper_id} 缺失 pdf_url，无法下载")

    raw_dir.mkdir(parents=True, exist_ok=True)
    target_path = raw_dir / f"{paper.paper_id}.pdf"
    part_path = raw_dir / f"{paper.paper_id}.pdf.part"

    channel = _select_channel(paper)
    client = HttpClientFactory.build_client(channel, proxy_cfg=proxy_cfg if channel == "overseas" else None)

    retrying = Retrying(
        stop=stop_after_attempt(3),
        wait=wait_fixed(retry_wait_seconds),
        retry=retry_if_exception_type((httpx.TimeoutException, _RetryableDownloadError)),
        reraise=True,
    )

    try:
        for attempt in retrying:
            with attempt:
                with client.stream("GET", url) as resp:
                    if resp.status_code in (429, 502, 503, 504):
                        raise _RetryableDownloadError(f"PDF 下载源瞬时故障 HTTP {resp.status_code}")
                    if resp.status_code >= 400:
                        raise PdfDownloadError(f"PDF 下载失败 HTTP {resp.status_code}: {url}")
                    with part_path.open("wb") as fh:
                        for chunk in resp.iter_bytes():
                            fh.write(chunk)
        verified = verify_pdf_file(part_path, min_bytes=min_bytes)
        part_path.replace(target_path)
        return VerifiedPdfResult(pdf_path=target_path, file_size=verified.file_size, sha256=verified.sha256)
    except httpx.TimeoutException as exc:
        raise PdfDownloadError(f"PDF 下载超时: {exc}") from exc
    except _RetryableDownloadError as exc:
        raise PdfDownloadError(str(exc)) from exc
    finally:
        client.close()
        if part_path.exists():
            part_path.unlink()


def parse_pdf_to_markdown(pdf_path: Path, *, min_readable_chars: int = 200) -> ParsedPdfResult:
    try:
        doc = pymupdf.open(str(pdf_path))
    except Exception as exc:
        raise InvalidPdfError(f"PDF 文件结构损坏无法打开: {exc}") from exc

    embedded_links: list[EmbeddedLink] = []
    seen_uris: set[str] = set()
    try:
        if doc.needs_pass:
            raise InvalidPdfError("PDF 文件已加密，无法提取文本")
        page_count = doc.page_count
        for idx, page in enumerate(doc, start=1):
            for link in page.get_links():
                uri = str(link.get("uri") or "").strip()
                if not uri or uri in seen_uris:
                    continue
                seen_uris.add(uri)
                rect = link.get("from")
                anchor = page.get_textbox(rect).strip() if rect else ""
                embedded_links.append(EmbeddedLink(anchor_text=anchor, uri=uri, page_num=idx))
    finally:
        doc.close()

    markdown = str(pymupdf4llm.to_markdown(str(pdf_path))).strip()
    effective_chars = len("".join(markdown.split()))
    return ParsedPdfResult(
        markdown=markdown,
        char_count=effective_chars,
        page_count=page_count,
        is_readable=effective_chars >= min_readable_chars,
        embedded_links=embedded_links,
    )


def _merge_keyword_windows(text: str, radius: int = 500, max_windows: int = 30) -> list[str]:
    spans: list[tuple[int, int]] = []
    for match in _WINDOW_KEYWORD_RE.finditer(text):
        start = max(0, match.start() - radius)
        end = min(len(text), match.end() + radius)
        if spans and start <= spans[-1][1]:
            spans[-1] = (spans[-1][0], max(spans[-1][1], end))
        else:
            spans.append((start, end))
            if len(spans) >= max_windows:
                break
    return [text[s:e].strip() for s, e in spans if text[s:e].strip()]


def extract_sections_from_markdown(
    markdown: str,
    paper: PaperMetaDTO,
    *,
    embedded_links: list[EmbeddedLink] | None = None,
    readme_snippet: str = "",
    max_chars: int = 24000,
    is_readable: bool = True,
) -> SectionBundleDTO:
    links = list(embedded_links or [])
    if not is_readable:
        return SectionBundleDTO(
            paper_id=paper.paper_id,
            paper_title=paper.title,
            venue=paper.venue,
            year=paper.year,
            repo_url=paper.repo_url,
            extraction_mode="unreadable_scanned",
            embedded_links=links,
            sections_md="",
            char_count=0,
            is_readable=False,
        )

    cleaned_md = _CTRL_RE.sub("", markdown)
    cleaned_readme = _CTRL_RE.sub("", readme_snippet).strip()

    splitter = MarkdownHeaderTextSplitter(
        headers_to_split_on=[("#", "h1"), ("##", "h2"), ("###", "h3"), ("####", "h4")],
        strip_headers=False,
    )
    docs = splitter.split_text(cleaned_md)

    high_priority: list[tuple[str, str]] = []
    normal_priority: list[tuple[str, str]] = []
    for doc in docs:
        heading_parts = [doc.metadata[k] for k in ("h1", "h2", "h3", "h4") if k in doc.metadata]
        if not heading_parts:
            continue
        heading_label = " > ".join(heading_parts)
        leaf_heading = heading_parts[-1]
        if _HIGH_PRIORITY_HEADING_RE.search(leaf_heading):
            high_priority.append((heading_label, doc.page_content.strip()))
        elif _WHITELIST_HEADING_RE.search(leaf_heading):
            normal_priority.append((heading_label, doc.page_content.strip()))

    matched_sections = high_priority + normal_priority
    if matched_sections:
        mode: Literal["header_whitelist", "keyword_window", "unreadable_scanned", "no_dataset_signal"] = "header_whitelist"
        matched_headings = [label for label, _ in matched_sections]
        body_blocks = [f"### [Section: {label}]\n{body}" for label, body in matched_sections]
    else:
        windows = _merge_keyword_windows(cleaned_md)
        if windows:
            mode = "keyword_window"
            matched_headings = []
            body_blocks = [f"### [Keyword Window {i + 1}]\n{w}" for i, w in enumerate(windows)]
        else:
            mode = "no_dataset_signal"
            matched_headings = []
            body_blocks = []

    meta_block = (
        f"# Paper Metadata\n"
        f"- Paper ID: {paper.paper_id}\n"
        f"- Title: {paper.title}\n"
        f"- Venue: {paper.venue} ({paper.year})\n"
        f"- Repo: {paper.repo_url or 'N/A'}\n"
    )
    links_block = ""
    if links:
        lines = [f"- [{lnk.anchor_text or 'link'}] {lnk.uri} (p.{lnk.page_num})" for lnk in links]
        links_block = "\n## Embedded Links\n" + "\n".join(lines) + "\n"

    readme_block = ""
    if cleaned_readme:
        readme_cap = max(200, max_chars // 4)
        snippet = cleaned_readme[:readme_cap]
        readme_block = f"\n## Repository README Snippet\n{snippet}\n"

    fixed_overhead = len(meta_block) + len(links_block) + len(readme_block) + 32
    remaining = max(0, max_chars - fixed_overhead)

    kept_body_parts: list[str] = []
    for block in body_blocks:
        if remaining <= 0:
            break
        if len(block) + 2 <= remaining:
            kept_body_parts.append(block)
            remaining -= len(block) + 2
        else:
            kept_body_parts.append(block[:remaining])
            remaining = 0

    sections_part = ("\n## Core Sections\n" + "\n\n".join(kept_body_parts) + "\n") if kept_body_parts else ""
    assembled = (meta_block + sections_part + links_block + readme_block).strip()
    if len(assembled) > max_chars:
        assembled = assembled[:max_chars]

    return SectionBundleDTO(
        paper_id=paper.paper_id,
        paper_title=paper.title,
        venue=paper.venue,
        year=paper.year,
        repo_url=paper.repo_url,
        extraction_mode=mode,
        matched_headings=matched_headings,
        embedded_links=links,
        sections_md=assembled,
        char_count=len(assembled),
        is_readable=True,
    )


def extract_sections(
    pdf_path: Path,
    paper: PaperMetaDTO,
    readme_snippet: str = "",
    max_chars: int = 24000,
) -> SectionBundleDTO:
    parsed = parse_pdf_to_markdown(pdf_path)
    return extract_sections_from_markdown(
        parsed.markdown,
        paper,
        embedded_links=parsed.embedded_links,
        readme_snippet=readme_snippet,
        max_chars=max_chars,
        is_readable=parsed.is_readable,
    )
