from __future__ import annotations

import hashlib
import io
import os
import re
import shlex
import shutil
import ssl
import stat
import subprocess
import sys
import tarfile
import time
import zipfile
from pathlib import Path
from typing import Any, Callable, Literal
from urllib.parse import quote, urljoin, urlparse

from bs4 import BeautifulSoup
import gdown
import git
import httpx
from huggingface_hub import snapshot_download
from pydantic import BaseModel
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_fixed

from pc_app.pipeline.ai_extractor import StructuredAIClient
from shared.config import DEFAULT_BUILDER_PYTHON, HttpClientFactory, ProxyConfig
from shared.normalizer import normalize_name
from shared.schemas import BatchTaskPlanItem, BuildCommandPlan, HtmlLinkSelection

_HTML_PREFIXES = (b"<!doctype html", b"<html", b"<head", b"<body")
_DATA_EXTENSIONS = (
    ".zip", ".tar.gz", ".tgz", ".csv", ".tsv", ".parquet", ".npz", ".npy",
    ".h5", ".hdf5", ".xlsx", ".xls", ".gz", ".7z", ".ts", ".json", ".txt",
    ".dat", ".arff", ".mat", ".bz2", ".xz",
)
_NOISE_FILENAMES = frozenset(
    {"robots.txt", "license.txt", "humans.txt", "manifest.json", "package.json", "composer.json", "tsconfig.json"}
)
DEFAULT_HF_BENCHMARK_REPOS: tuple[str, ...] = (
    "thuml/Time-Series-Library",
    "autogluon/chronos_datasets",
    "Salesforce/lotsa_data",
)
_BENCHMARK_NORM_ALIASES: dict[str, tuple[str, ...]] = {
    "ili": ("ili", "nationalillness", "illness"),
    "exchangerate": ("exchangerate", "exchange"),
    "electricity": ("electricity", "electricityconsumption", "ecl"),
    "electricityconsumptiondataset": ("electricity", "electricityconsumption", "ecl"),
    "traffic": ("traffic",),
    "weather": ("weather",),
    "etth1": ("etth1",),
    "etth2": ("etth2",),
    "ettm1": ("ettm1",),
    "ettm2": ("ettm2",),
    "solar": ("solar", "solarenergy", "solaral"),
}
_RESTRICTED_DOMAINS: dict[str, str] = {
    "physionet.org": "该链接为受限实名医学库（PhysioNet），需实名认证并签协议登录后人工获取，无法匿名自动下载",
    "kaggle.com": "该链接为 Kaggle 平台受限数据集，需登录账号或配置 Kaggle API Token 后人工获取，无法匿名自动下载",
}
_ZENODO_RECORD_RE = re.compile(r"(?:zenodo\.org/records?/|10\.5281/zenodo\.)(\d+)", re.IGNORECASE)
_UCI_DATASET_ID_RE = re.compile(r"archive\.ics\.uci\.edu/dataset/(\d+)", re.IGNORECASE)
_UCI_ZIP_RE = re.compile(r"/static/public/\d+/[^\s\"'<>]+\.zip", re.IGNORECASE)
_GITHUB_REPO_RE = re.compile(r"https?://(?:www\.)?github\.com/([^/\s]+)/([^/\s#?]+)", re.IGNORECASE)
_CONTENT_DISP_FILENAME_RE = re.compile(r'filename\*?=(?:UTF-8\'\')?"?([^";\r\n]+)"?', re.IGNORECASE)
_CONTENT_RANGE_TOTAL_RE = re.compile(r"bytes\s+\d+-\d+/(\d+)", re.IGNORECASE)
_SEMANTIC_DL_KEYWORDS = ("download", "export", "csv", "zip", "dataset", "archive", "data", "tar", "xlsx", "xls")
_HTML_NAV_SYSTEM_PROMPT = """你是科研数据集网页导航专家。
请仅从用户提供的真实候选链接清单（candidates）中，选出最可能指向目标时间序列数据集文件下载或数据子目录的 1 条链接，严格按 HtmlLinkSelection JSON Schema 返回。
硬性规则：
1. selected_url 必须原样逐字来自 candidates 列表，严禁修改或编造任何未出现的 URL；
2. 若候选指向直接文件下载接口，设 action="download_file"；若指向年份目录/下载子页，设 action="follow_page"；
3. 若页面只是无关介绍、登录墙或交互仪表盘且无下载入口，设 action="none" 且 selected_url=""。"""
_README_GDRIVE_RE = re.compile(r"https?://drive\.google\.com/(?:drive/folders/|file/d/|uc\?)[^\s\"'<>)\]]+", re.IGNORECASE)
_README_HF_RE = re.compile(r"https?://huggingface\.co/datasets/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", re.IGNORECASE)
_README_ZENODO_RE = re.compile(r"https?://zenodo\.org/records?/\d+", re.IGNORECASE)
_README_DIRECT_FILE_RE = re.compile(
    r"https?://[^\s\"'<>)\]]+\.(?:zip|tar\.gz|tgz|csv|parquet|npz|h5)(?:\?[^\s\"'<>)\]]+)?",
    re.IGNORECASE,
)
_ALLOWED_EXECUTABLES = frozenset({"python", "python3", "bash", "sh", "unzip", "tar"})
_FORBIDDEN_SHELL_PATTERNS = (";", "&&", "||", "|", "`", "$(", ">", "<", "\n", "\r")
_FORBIDDEN_TOKENS = frozenset(
    {"rm", "del", "sudo", "chmod", "chown", "curl", "wget", "powershell", "cmd", "nc", "netcat", "eval", "exec"}
)
_WIN_DRIVE_RE = re.compile(r"^[A-Za-z]:")

CODE_BUILD_SYSTEM_PROMPT = """你是时序预测数据集仓库构建分析专家。
请仅根据给定的仓库目录树与 README.md 内容，严格按 BuildCommandPlan JSON Schema 输出构建数据集所需的安全命令列表与预期产出文件相对路径。
硬性约束：
1. 命令可执行前缀仅允许 python / python3 / bash / sh / unzip / tar；
2. 严禁使用任何管道符、命令拼接符、重定向或越出仓库目录的路径（禁止 .. 或绝对路径）；
3. 严禁编造仓库中不存在的脚本文件。"""


class AcquireError(RuntimeError):
    pass


class AcquireTimeoutError(AcquireError):
    pass


class CapacityOverflowError(AcquireError):
    pass


class RestrictedSourceError(AcquireError):
    pass


class CommandSafetyError(ValueError):
    pass


class _RetryableHttpError(AcquireError):
    pass


class SizeProbeResult(BaseModel):
    estimated_bytes: int | None = None
    restricted_reason: str = ""
    resolved_url: str = ""


class DownloadProgress(BaseModel):
    slug: str
    filename: str
    downloaded_bytes: int
    total_bytes: int | None = None
    percent: float | None = None
    speed_bps: float = 0.0
    resumed_from_bytes: int = 0
    eta_seconds: int | None = None
    active: bool = True


class AcquireArtifact(BaseModel):
    dataset_id: int
    slug: str
    local_path: Path
    tool_used: str
    branch_type: Literal["direct_download", "code_build"]


class VerificationResult(BaseModel):
    dataset_id: int
    local_path: Path
    passed: bool
    file_size: int = 0
    sha256: str = ""
    failure_reason: str = ""


def _check_restricted_source(url: str) -> str:
    host = (urlparse(url).hostname or "").lower()
    for domain, reason in _RESTRICTED_DOMAINS.items():
        if host == domain or host.endswith(f".{domain}"):
            return reason
    return ""


def resolve_builder_python(
    preferred_path: str | Path | None = None,
    *,
    check_default_conda: bool = True,
) -> str:
    if preferred_path is not None and str(preferred_path).strip():
        cand = Path(preferred_path)
        if cand.is_file():
            return str(cand)
    if check_default_conda:
        env_override = os.environ.get("TSM_BUILDER_PYTHON", "").strip()
        if env_override and Path(env_override).is_file():
            return env_override
        default_cand = Path(DEFAULT_BUILDER_PYTHON)
        if default_cand.is_file():
            return str(default_cand)
    return sys.executable


def _infer_filename_from_url(url: str, slug: str, download_tool: str = "httpx") -> str:
    parsed = urlparse(url)
    candidate = Path(parsed.path).name
    if candidate and "." in candidate:
        ext = candidate.rsplit(".", 1)[-1]
        if ext and not ext.isdigit():
            return candidate
    if download_tool == "gdown":
        return f"{slug}.zip"
    return f"{slug}.csv"


def _infer_filename(plan_item: BatchTaskPlanItem) -> str:
    return _infer_filename_from_url(plan_item.source_url, plan_item.slug, plan_item.download_tool)


def probe_remote_size(
    plan_item: BatchTaskPlanItem,
    proxy_cfg: ProxyConfig | None,
    *,
    timeout: float = 10.0,
) -> SizeProbeResult:
    url = plan_item.source_url.strip()
    restricted = _check_restricted_source(url)
    if restricted:
        return SizeProbeResult(estimated_bytes=None, restricted_reason=restricted, resolved_url=url)

    if not url.startswith(("http://", "https://")) or plan_item.branch_type == "code_build":
        return SizeProbeResult(estimated_bytes=None, restricted_reason="", resolved_url=url)

    client = HttpClientFactory.build_client("overseas", proxy_cfg=proxy_cfg, timeout=timeout)
    try:
        zen_match = _ZENODO_RECORD_RE.search(url)
        if zen_match:
            record_id = zen_match.group(1)
            resp = client.get(f"https://zenodo.org/api/records/{record_id}")
            if resp.status_code == 200:
                files = resp.json().get("files") or []
                sizes = [int(f["size"]) for f in files if isinstance(f, dict) and isinstance(f.get("size"), int) and f["size"] > 0]
                if sizes:
                    return SizeProbeResult(estimated_bytes=sum(sizes), resolved_url=url)
            return SizeProbeResult(estimated_bytes=None, resolved_url=url)

        resp = client.head(url)
        final_url = str(resp.url)
        final_restricted = _check_restricted_source(final_url)
        if final_restricted:
            return SizeProbeResult(estimated_bytes=None, restricted_reason=final_restricted, resolved_url=final_url)
        ctype = (resp.headers.get("content-type") or "").lower()
        clen = resp.headers.get("content-length")
        if "text/html" not in ctype and clen and clen.isdigit() and int(clen) > 0:
            return SizeProbeResult(estimated_bytes=int(clen), resolved_url=final_url)
        return SizeProbeResult(estimated_bytes=None, resolved_url=final_url)
    except Exception:
        return SizeProbeResult(estimated_bytes=None, resolved_url=url)
    finally:
        client.close()


def _default_datahugger_download(
    *,
    resource: str,
    output_dir: Path,
    max_file_size: int | None,
    proxy_url: str | None,
) -> Path:
    import datahugger

    old_http = os.environ.get("HTTP_PROXY")
    old_https = os.environ.get("HTTPS_PROXY")
    try:
        if proxy_url:
            os.environ["HTTP_PROXY"] = proxy_url
            os.environ["HTTPS_PROXY"] = proxy_url
        datahugger.get(
            resource,
            str(output_dir),
            max_file_size=max_file_size,
            unzip=False,
            progress=False,
        )
        files = [
            p
            for p in output_dir.rglob("*")
            if p.is_file() and not p.name.startswith(".") and not p.name.endswith(".part")
        ]
        if not files:
            raise AcquireError(f"datahugger 未能从 {resource} 下载到有效数据文件（可能均超过容量上限或不受支持）")
        files.sort(key=lambda p: p.stat().st_size, reverse=True)
        return files[0]
    except AcquireError:
        raise
    except Exception as exc:
        raise AcquireError(f"datahugger 学术仓库下载失败 ({resource}): {exc}") from exc
    finally:
        if old_http is None:
            os.environ.pop("HTTP_PROXY", None)
        else:
            os.environ["HTTP_PROXY"] = old_http
        if old_https is None:
            os.environ.pop("HTTPS_PROXY", None)
        else:
            os.environ["HTTPS_PROXY"] = old_https


def _infer_filename_from_response(
    url: str,
    slug: str,
    content_disposition: str = "",
    content_type: str = "",
    download_tool: str = "httpx",
) -> str:
    if content_disposition:
        m = _CONTENT_DISP_FILENAME_RE.search(content_disposition)
        if m:
            raw_name = Path(m.group(1).strip().strip('"').strip("'")).name
            if raw_name and "." in raw_name:
                return raw_name
    parsed = urlparse(url)
    candidate = Path(parsed.path).name
    if candidate and "." in candidate:
        ext = candidate.rsplit(".", 1)[-1]
        if ext and not ext.isdigit() and ext.lower() not in ("htm", "html", "php", "asp", "aspx", "jsp"):
            return candidate
    ct = content_type.lower()
    if "zip" in ct:
        return f"{slug}.zip"
    if "gzip" in ct or "x-tar" in ct:
        return f"{slug}.tar.gz"
    if "spreadsheetml" in ct:
        return f"{slug}.xlsx"
    if "ms-excel" in ct:
        return f"{slug}.xls"
    if "json" in ct:
        return f"{slug}.json"
    if "csv" in ct:
        return f"{slug}.csv"
    return _infer_filename_from_url(url, slug, download_tool)


def _resolve_uci_api_download_url(final_url: str, client: httpx.Client | None) -> str | None:
    if client is None:
        return None
    m = _UCI_DATASET_ID_RE.search(final_url)
    if not m:
        return None
    uci_id = m.group(1)
    try:
        resp = client.get("https://archive.ics.uci.edu/api/dataset", params={"id": uci_id}, timeout=10.0)
        if resp.status_code != 200:
            return None
        payload = resp.json()
        data_url = (payload.get("data") or {}).get("data_url") if isinstance(payload, dict) else None
        if isinstance(data_url, str) and data_url.strip().startswith(("http://", "https://")):
            return data_url.strip()
    except Exception:
        return None
    return None


def _is_non_html_download_head(resp: httpx.Response) -> bool:
    if resp.status_code >= 400:
        return False
    disp = (resp.headers.get("content-disposition") or "").lower()
    if "attachment" in disp:
        return True
    ctype = (resp.headers.get("content-type") or "").lower()
    if not ctype or "text/html" in ctype or "image/" in ctype or "text/css" in ctype or "javascript" in ctype:
        return False
    return any(
        tok in ctype
        for tok in ("zip", "gzip", "tar", "csv", "octet-stream", "excel", "spreadsheet", "parquet", "json", "text/plain")
    )


def _resolve_html_download_link(
    html_text: str,
    final_url: str,
    client: httpx.Client | None = None,
) -> str | None:
    uci_match = _UCI_ZIP_RE.search(html_text)
    if uci_match:
        return urljoin(final_url, uci_match.group(0))

    uci_api_url = _resolve_uci_api_download_url(final_url, client)
    if uci_api_url:
        return uci_api_url

    soup = BeautifulSoup(html_text, "lxml")
    page = urlparse(final_url)
    if (page.hostname == "www.ncei.noaa.gov"
            and page.path.startswith("/data/global-summary-of-the-day/access/")
            and soup.find("a", href=re.compile(r"(?:^|/)\d{11}\.csv(?:$|\?)", re.I))):
        raise RestrictedSourceError(
            "NOAA 目录按年份和站点拆分，不能将单站点 CSV 当作全球数据集。请指定所需范围的完整归档链接。"
        )
    semantic_candidates: list[str] = []
    seen_semantic: set[str] = set()

    for anchor in soup.find_all("a", href=True):
        href = str(anchor["href"]).strip()
        if not href or href.startswith(("#", "javascript:", "mailto:")):
            continue
        abs_url = urljoin(final_url, href)
        path_low = urlparse(abs_url).path.lower()
        fname = Path(path_low).name
        if fname in _NOISE_FILENAMES:
            continue
        if any(path_low.endswith(ext) for ext in _DATA_EXTENSIONS):
            return abs_url

        if client is not None and abs_url not in seen_semantic:
            text_low = anchor.get_text(" ", strip=True).lower()
            has_dl_attr = anchor.has_attr("download")
            url_low = abs_url.lower()
            if (
                has_dl_attr
                or any(k in url_low for k in ("/download", "download=", "export", "format=csv", "format=zip"))
                or any(k in text_low for k in ("download data", "download csv", "download zip", "download dataset", "export csv"))
            ):
                seen_semantic.add(abs_url)
                semantic_candidates.append(abs_url)

    if client is not None:
        for cand_url in semantic_candidates[:3]:
            try:
                head_resp = client.head(cand_url, timeout=6.0)
                if _is_non_html_download_head(head_resp):
                    return str(head_resp.url)
            except Exception:
                continue

    return None


def _extract_html_link_candidates(html_text: str, page_url: str, *, limit: int = 40) -> list[dict[str, str]]:
    soup = BeautifulSoup(html_text, "lxml")
    scored: list[tuple[int, str, str]] = []
    seen: set[str] = set()
    for anchor in soup.find_all("a", href=True):
        href = str(anchor["href"]).strip()
        if not href or href.startswith(("#", "javascript:", "mailto:", "tel:")):
            continue
        abs_url = urljoin(page_url, href)
        if not abs_url.startswith(("http://", "https://")) or abs_url in seen:
            continue
        if _check_restricted_source(abs_url):
            continue
        seen.add(abs_url)
        label = anchor.get_text(" ", strip=True)[:60]
        combined = f"{abs_url.lower()} {label.lower()}"
        score = 0
        if any(k in combined for k in _SEMANTIC_DL_KEYWORDS):
            score += 3
        if re.search(r"20[12]\d", combined):
            score += 2
        if any(bad in combined for bad in ("privacy", "terms", "login", "signin", "signup", "twitter", "facebook", "linkedin")):
            score -= 4
        scored.append((score, abs_url, label))

    scored.sort(key=lambda x: x[0], reverse=True)
    return [{"url": url, "text": label} for _, url, label in scored[:limit]]


def _ai_select_html_link(
    html_text: str,
    page_url: str,
    plan_item: BatchTaskPlanItem,
    ai_client: StructuredAIClient,
) -> HtmlLinkSelection | None:
    candidates = _extract_html_link_candidates(html_text, page_url, limit=40)
    if not candidates:
        return None
    valid_urls = {c["url"] for c in candidates}
    import json as _json

    user_msg = _json.dumps(
        {
            "target_dataset_slug": plan_item.slug,
            "current_page_url": page_url,
            "candidates": candidates,
        },
        ensure_ascii=False,
    )
    try:
        sel = ai_client.create(
            response_model=HtmlLinkSelection,
            messages=[
                {"role": "system", "content": _HTML_NAV_SYSTEM_PROMPT},
                {"role": "user", "content": user_msg},
            ],
            max_retries=1,
            temperature=0.0,
        )
    except Exception:
        return None

    chosen = sel.selected_url.strip()
    if sel.action == "none" or not chosen or chosen not in valid_urls:
        return None
    return sel


def _extract_readme_data_link_from_text(readme_text: str) -> tuple[str, str] | None:
    if not readme_text:
        return None
    for tool, pattern in (
        ("datahugger", _README_ZENODO_RE),
        ("huggingface_hub", _README_HF_RE),
        ("gdown", _README_GDRIVE_RE),
        ("httpx", _README_DIRECT_FILE_RE),
    ):
        match = pattern.search(readme_text)
        if match:
            found_url = match.group(0).rstrip(".,);]")
            if "shields.io" in found_url.lower():
                continue
            return tool, found_url
    return None


def _fetch_repo_readme_data_link(repo_url: str, client: httpx.Client) -> tuple[str, str] | None:
    m = _GITHUB_REPO_RE.search(repo_url.strip())
    if not m:
        return None
    owner = m.group(1)
    repo = m.group(2).removesuffix(".git")
    for branch in ("HEAD", "main", "master"):
        raw_url = f"https://raw.githubusercontent.com/{owner}/{repo}/{branch}/README.md"
        try:
            resp = client.get(raw_url, timeout=10.0)
            if resp.status_code == 200 and resp.text:
                link = _extract_readme_data_link_from_text(resp.text[:24000])
                if link is not None:
                    return link
                break
        except Exception:
            continue
    return None


def _resolve_hf_benchmark_file(
    plan_item: BatchTaskPlanItem,
    client: httpx.Client,
    hf_benchmark_repos: list[str],
) -> tuple[str, str] | None:
    norm_slug = normalize_name(plan_item.slug)
    if not norm_slug:
        return None
    accepted_norms = set(_BENCHMARK_NORM_ALIASES.get(norm_slug, (norm_slug,)))
    accepted_norms.add(norm_slug)

    for repo_id in hf_benchmark_repos:
        tree_url = f"https://huggingface.co/api/datasets/{repo_id}/tree/main"
        try:
            resp = client.get(tree_url, params={"recursive": "true"}, timeout=12.0)
            if resp.status_code != 200:
                continue
            entries = resp.json()
            if not isinstance(entries, list):
                continue
        except Exception:
            continue

        for entry in entries:
            if not isinstance(entry, dict) or entry.get("type") != "file":
                continue
            rel_path = str(entry.get("path") or "").strip("/")
            if not rel_path:
                continue
            low_path = rel_path.lower()
            if not any(low_path.endswith(ext) for ext in _DATA_EXTENSIONS):
                continue
            stem = Path(rel_path).name
            for suffix in (".tar.gz", ".csv", ".zip", ".parquet", ".npz", ".npy", ".ts", ".h5", ".xlsx", ".gz"):
                if stem.lower().endswith(suffix):
                    stem = stem[: -len(suffix)]
                    break
            if normalize_name(stem) in accepted_norms:
                dl_url = f"https://huggingface.co/datasets/{repo_id}/resolve/main/{rel_path}"
                return dl_url, Path(rel_path).name
    return None


def _stream_http_file(
    client: httpx.Client,
    url: str,
    part: Path,
    *,
    max_bytes: int | None,
    retry_wait_seconds: float,
    slug: str = "",
    filename: str = "",
    on_progress: Callable[[DownloadProgress], None] | None = None,
    max_resumes: int = 12,
    max_no_progress_retries: int = 3,
) -> tuple[str, str, str]:
    transient_excs = (
        httpx.TimeoutException,
        httpx.RemoteProtocolError,
        httpx.ReadError,
        httpx.ConnectError,
        ssl.SSLError,
        OSError,
        _RetryableHttpError,
    )
    final_url = url
    content_type = ""
    content_disposition = ""
    resume_count = 0
    no_progress_failures = 0
    display_name = filename or part.name.removesuffix(".part")

    def _emit_progress(
        downloaded: int,
        total: int | None,
        speed: float,
        resumed_from: int,
        *,
        active: bool = True,
    ) -> None:
        if on_progress is None:
            return
        pct: float | None = None
        eta: int | None = None
        if total is not None and total > 0:
            pct = min(round(downloaded * 100.0 / total, 1), 100.0)
            if speed > 1.0 and downloaded < total:
                eta = int((total - downloaded) / speed)
            elif downloaded >= total:
                eta = 0
        on_progress(
            DownloadProgress(
                slug=slug,
                filename=display_name,
                downloaded_bytes=downloaded,
                total_bytes=total,
                percent=pct,
                speed_bps=round(speed, 1),
                resumed_from_bytes=resumed_from,
                eta_seconds=eta,
                active=active,
            )
        )

    while True:
        offset = part.stat().st_size if part.is_file() else 0
        req_headers = {"Range": f"bytes={offset}-"} if offset > 0 else {}
        try:
            with client.stream("GET", url, headers=req_headers) as resp:
                if resp.status_code == 416 and offset > 0:
                    part.unlink(missing_ok=True)
                    no_progress_failures += 1
                    if no_progress_failures >= max_no_progress_retries:
                        raise AcquireError(f"续传范围无效 HTTP 416: {url}")
                    continue
                if resp.status_code in (429, 502, 503, 504):
                    raise _RetryableHttpError(f"下载源瞬时故障 HTTP {resp.status_code}")
                if resp.status_code >= 400:
                    raise AcquireError(f"直接下载失败 HTTP {resp.status_code}: {url}")

                final_url = str(resp.url)
                final_restricted = _check_restricted_source(final_url)
                if final_restricted:
                    raise RestrictedSourceError(final_restricted)

                content_type = (resp.headers.get("content-type") or "").lower()
                content_disposition = resp.headers.get("content-disposition") or ""
                clen_raw = resp.headers.get("content-length")
                clen = int(clen_raw) if (clen_raw and clen_raw.isdigit()) else None

                if resp.status_code == 206 and offset > 0:
                    start = re.match(r"bytes (\d+)-", resp.headers.get("content-range", ""), re.I)
                    if start is None or int(start.group(1)) != offset:
                        raise AcquireError("续传响应起始位置与断点不一致")
                    mode = "ab"
                    resumed_from = offset
                    received = offset
                    cr_match = _CONTENT_RANGE_TOTAL_RE.search(resp.headers.get("content-range") or "")
                    if cr_match:
                        total_bytes: int | None = int(cr_match.group(1))
                    elif clen is not None:
                        total_bytes = offset + clen
                    else:
                        total_bytes = None
                else:
                    mode = "wb"
                    resumed_from = 0
                    received = 0
                    total_bytes = clen

                if max_bytes is not None and total_bytes is not None and total_bytes > max_bytes:
                    part.unlink(missing_ok=True)
                    raise CapacityOverflowError(f"目标文件体积 {total_bytes} B 超过当前批次容量上限 {max_bytes} B")

                t_start = time.monotonic()
                session_bytes = 0
                last_emit = 0.0
                _emit_progress(received, total_bytes, 0.0, resumed_from, active=True)

                with part.open(mode) as fh:
                    for chunk in resp.iter_bytes():
                        if not chunk:
                            continue
                        received += len(chunk)
                        session_bytes += len(chunk)
                        if max_bytes is not None and received > max_bytes:
                            fh.close()
                            part.unlink(missing_ok=True)
                            raise CapacityOverflowError(
                                f"流式下载体积已超过当前批次容量上限（80 GB 门控，限制 {max_bytes} B）"
                            )
                        fh.write(chunk)
                        now_t = time.monotonic()
                        if on_progress is not None and (now_t - last_emit) >= 0.8:
                            speed = session_bytes / max(now_t - t_start, 0.001)
                            _emit_progress(received, total_bytes, speed, resumed_from, active=True)
                            last_emit = now_t

                if resp.status_code == 206 and total_bytes is not None and received != total_bytes:
                    raise httpx.ReadError(f"断点分段未传完：{received}/{total_bytes} B")
                elapsed = max(time.monotonic() - t_start, 0.001)
                _emit_progress(received, total_bytes or received, session_bytes / elapsed, resumed_from, active=False)
                return final_url, content_type, content_disposition
        except (CapacityOverflowError, RestrictedSourceError, AcquireError):
            if not isinstance(sys.exc_info()[1], _RetryableHttpError):
                raise
            # _RetryableHttpError 落入下方断点续传重试逻辑
            exc: Exception = sys.exc_info()[1]  # type: ignore[assignment]
        except transient_excs as exc_caught:
            exc = exc_caught

        after_bytes = part.stat().st_size if part.is_file() else 0
        if after_bytes > offset and resume_count < max_resumes:
            resume_count += 1
            no_progress_failures = 0
            if retry_wait_seconds > 0:
                time.sleep(retry_wait_seconds)
            continue

        no_progress_failures += 1
        if no_progress_failures >= max_no_progress_retries:
            if isinstance(exc, (httpx.TimeoutException, _RetryableHttpError)):
                raise AcquireTimeoutError(f"直接下载超时或中断（重试 {max_no_progress_retries} 次失败）: {exc}") from exc
            raise AcquireError(f"直接下载连接中断（续传 {resume_count} 次后仍失败）: {exc}") from exc
        if retry_wait_seconds > 0:
            time.sleep(retry_wait_seconds)


def _extract_hf_repo_id(url: str) -> str:
    path = urlparse(url).path.strip("/")
    parts = path.split("/")
    if len(parts) >= 3 and parts[0] == "datasets":
        return f"{parts[1]}/{parts[2]}"
    if len(parts) >= 2:
        return f"{parts[0]}/{parts[1]}"
    raise AcquireError(f"无法从 HuggingFace URL 解析 repo_id: {url}")


def _default_hf_download(*, repo_id: str, local_dir: Path, proxy_url: str | None) -> Path:
    old_http = os.environ.get("HTTP_PROXY")
    old_https = os.environ.get("HTTPS_PROXY")
    try:
        if proxy_url:
            os.environ["HTTP_PROXY"] = proxy_url
            os.environ["HTTPS_PROXY"] = proxy_url
        out_dir = Path(snapshot_download(repo_id=repo_id, repo_type="dataset", local_dir=str(local_dir)))
        files = [p for p in out_dir.rglob("*") if p.is_file() and not p.name.startswith(".")]
        if not files:
            raise AcquireError(f"HuggingFace 仓库 {repo_id} 未产出数据文件")
        return files[0]
    finally:
        if old_http is None:
            os.environ.pop("HTTP_PROXY", None)
        else:
            os.environ["HTTP_PROXY"] = old_http
        if old_https is None:
            os.environ.pop("HTTPS_PROXY", None)
        else:
            os.environ["HTTPS_PROXY"] = old_https


def _download_zenodo_via_api(
    record_id: str,
    target_dir: Path,
    proxy_cfg: ProxyConfig | None,
    *,
    max_bytes: int | None,
    retry_wait_seconds: float,
    slug: str = "",
    on_progress: Callable[[DownloadProgress], None] | None = None,
) -> Path:
    client = HttpClientFactory.build_client("overseas", proxy_cfg=proxy_cfg)
    try:
        parts = [p for p in target_dir.glob("*.part") if p.is_file() and not p.is_symlink()]
        expected_size = None
        if len(parts) == 1:
            key = parts[0].name.removesuffix(".part")
            file_url = f"https://zenodo.org/records/{record_id}/files/{quote(key, safe='')}?download=1"
        else:
            resp = client.get(f"https://zenodo.org/api/records/{record_id}")
            if resp.status_code != 200:
                raise AcquireError(f"Zenodo 记录 {record_id} 请求失败 HTTP {resp.status_code}")
            files = [f for f in (resp.json().get("files") or []) if isinstance(f, dict)]
            if not files:
                raise AcquireError(f"Zenodo 记录 {record_id} 未提供可下载文件")
            picked = max(files, key=lambda f: int(f.get("size") or 0))
            file_url = (picked.get("links") or {}).get("self") or (picked.get("links") or {}).get("download")
            key = Path(str(picked.get("key") or f"zenodo_{record_id}.zip")).name
            expected_size = picked.get("size")
            if not file_url:
                raise AcquireError(f"Zenodo 记录 {record_id} 缺少文件链接")
        dest = target_dir / key
        part = target_dir / f"{key}.part"
        _stream_http_file(
            client,
            str(file_url),
            part,
            max_bytes=max_bytes,
            retry_wait_seconds=retry_wait_seconds,
            slug=slug,
            filename=key,
            on_progress=on_progress,
        )
        if expected_size and part.stat().st_size != int(expected_size):
            raise AcquireError(f"Zenodo 文件长度不匹配：{key}")
        part.replace(dest)
        return dest
    except httpx.TimeoutException as exc:
        raise AcquireTimeoutError(f"Zenodo 记录 {record_id} 请求超时: {exc}") from exc
    except (httpx.HTTPError, ValueError) as exc:
        raise AcquireError(f"Zenodo 记录 {record_id} 请求或解析失败: {exc}") from exc
    finally:
        client.close()


def execute_direct_download(
    plan_item: BatchTaskPlanItem,
    staging_dir: Path,
    proxy_cfg: ProxyConfig | None,
    *,
    retry_wait_seconds: float = 0.5,
    max_bytes: int | None = None,
    gdown_fn: Callable[..., Any] | None = None,
    hf_download_fn: Callable[..., Path] | None = None,
    datahugger_fn: Callable[..., Path] | None = None,
    ai_client: StructuredAIClient | None = None,
    fallback_repo_urls: list[str] | None = None,
    hf_benchmark_repos: list[str] | None = None,
    on_progress: Callable[[DownloadProgress], None] | None = None,
) -> AcquireArtifact:
    restricted = _check_restricted_source(plan_item.source_url)
    if restricted:
        raise RestrictedSourceError(restricted)

    target_dir = staging_dir / plan_item.slug
    target_dir.mkdir(parents=True, exist_ok=True)
    proxy_url = proxy_cfg.url if proxy_cfg is not None else None
    already_tried_datahugger = False

    if plan_item.download_tool == "datahugger":
        if datahugger_fn is None:
            zen_match = _ZENODO_RECORD_RE.search(plan_item.source_url)
            if zen_match:
                zen_out = _download_zenodo_via_api(
                    zen_match.group(1),
                    target_dir,
                    proxy_cfg,
                    max_bytes=max_bytes,
                    retry_wait_seconds=retry_wait_seconds,
                    slug=plan_item.slug,
                    on_progress=on_progress,
                )
                return AcquireArtifact(
                    dataset_id=plan_item.dataset_id,
                    slug=plan_item.slug,
                    local_path=zen_out,
                    tool_used="httpx",
                    branch_type="direct_download",
                )
        runner = datahugger_fn or _default_datahugger_download
        already_tried_datahugger = True
        try:
            out_path = runner(
                resource=plan_item.source_url,
                output_dir=target_dir,
                max_file_size=max_bytes,
                proxy_url=proxy_url,
            )
            resolved_out = Path(out_path)
            if not resolved_out.is_file():
                raise AcquireError(f"datahugger 下载未产出有效文件: {plan_item.source_url}")
            return AcquireArtifact(
                dataset_id=plan_item.dataset_id,
                slug=plan_item.slug,
                local_path=resolved_out,
                tool_used="datahugger",
                branch_type="direct_download",
            )
        except CapacityOverflowError:
            raise
        except Exception:
            if datahugger_fn is not None:
                raise
            # 生产模式下 datahugger 不支持该协议（如 UCI DOI 10.24432/*）时，自动回退至 httpx + 落地页解析

    if plan_item.download_tool == "gdown":
        if gdown_fn is None and "/drive/folders/" in plan_item.source_url.lower():
            old_http = os.environ.get("HTTP_PROXY")
            old_https = os.environ.get("HTTPS_PROXY")
            try:
                if proxy_url:
                    os.environ["HTTP_PROXY"] = proxy_url
                    os.environ["HTTPS_PROXY"] = proxy_url
                gdown.download_folder(url=plan_item.source_url, output=str(target_dir), quiet=True)
            finally:
                if old_http is None:
                    os.environ.pop("HTTP_PROXY", None)
                else:
                    os.environ["HTTP_PROXY"] = old_http
                if old_https is None:
                    os.environ.pop("HTTPS_PROXY", None)
                else:
                    os.environ["HTTPS_PROXY"] = old_https
            files = [p for p in target_dir.rglob("*") if p.is_file() and not p.name.startswith(".")]
            if not files:
                raise AcquireError(f"gdown 文件夹下载未产出文件: {plan_item.source_url}")
            files.sort(key=lambda p: p.stat().st_size, reverse=True)
            return AcquireArtifact(
                dataset_id=plan_item.dataset_id,
                slug=plan_item.slug,
                local_path=files[0],
                tool_used="gdown",
                branch_type="direct_download",
            )
        dest = target_dir / _infer_filename(plan_item)
        runner = gdown_fn or (lambda *, url, output, proxy: gdown.download(url=url, output=output, proxy=proxy, quiet=True))
        result = runner(url=plan_item.source_url, output=str(dest), proxy=proxy_url)
        if not result or not Path(result).is_file():
            raise AcquireError(f"gdown 下载失败或返回空路径: {plan_item.source_url}")
        return AcquireArtifact(
            dataset_id=plan_item.dataset_id,
            slug=plan_item.slug,
            local_path=Path(result),
            tool_used="gdown",
            branch_type="direct_download",
        )

    if plan_item.download_tool == "huggingface_hub":
        repo_id = _extract_hf_repo_id(plan_item.source_url)
        runner = hf_download_fn or _default_hf_download
        out_path = runner(repo_id=repo_id, local_dir=target_dir, proxy_url=proxy_url)
        return AcquireArtifact(
            dataset_id=plan_item.dataset_id,
            slug=plan_item.slug,
            local_path=Path(out_path),
            tool_used="huggingface_hub",
            branch_type="direct_download",
        )

    def _is_html_payload(part_path: Path, ctype: str) -> bool:
        with part_path.open("rb") as stream:
            head = stream.read(512).lstrip().lower()
        return ("text/html" in ctype) or any(head.startswith(p) for p in _HTML_PREFIXES)

    def _save_non_html(part_path: Path, resolved_url: str, ctype: str, cdisp: str) -> AcquireArtifact:
        final_name = _infer_filename_from_response(resolved_url, plan_item.slug, cdisp, ctype, "httpx")
        final_dest = target_dir / final_name
        part_path.replace(final_dest)
        return AcquireArtifact(
            dataset_id=plan_item.dataset_id,
            slug=plan_item.slug,
            local_path=final_dest,
            tool_used="httpx",
            branch_type="direct_download",
        )

    initial_name = _infer_filename(plan_item)
    part = target_dir / f"{initial_name}.part"
    client = HttpClientFactory.build_client("overseas", proxy_cfg=proxy_cfg)
    try:
        final_url, content_type, content_disp = _stream_http_file(
            client,
            plan_item.source_url,
            part,
            max_bytes=max_bytes,
            retry_wait_seconds=retry_wait_seconds,
            slug=plan_item.slug,
            filename=initial_name,
            on_progress=on_progress,
        )
        if not _is_html_payload(part, content_type):
            return _save_non_html(part, final_url, content_type, content_disp)

        # HTML 落地页多级解析（静态直链/UCI API/语义下载按钮 → 最多 2 跳零幻觉 AI 导航）
        cur_html = part.read_text(encoding="utf-8", errors="ignore")
        cur_url = final_url
        if part.exists():
            part.unlink()
        visited_urls: set[str] = {plan_item.source_url, cur_url}

        for hop in range(3):
            resolved_file_url = _resolve_html_download_link(cur_html, cur_url, client=client)
            if resolved_file_url and resolved_file_url not in visited_urls:
                visited_urls.add(resolved_file_url)
                hop_name = _infer_filename_from_url(resolved_file_url, plan_item.slug, "httpx")
                part = target_dir / f"{hop_name}.part"
                dl_url, dl_ct, dl_cd = _stream_http_file(
                    client,
                    resolved_file_url,
                    part,
                    max_bytes=max_bytes,
                    retry_wait_seconds=retry_wait_seconds,
                    slug=plan_item.slug,
                    filename=hop_name,
                    on_progress=on_progress,
                )
                if not _is_html_payload(part, dl_ct):
                    return _save_non_html(part, dl_url, dl_ct, dl_cd)
                if part.exists():
                    part.unlink()

            if hop >= 2 or ai_client is None:
                break

            selection = _ai_select_html_link(cur_html, cur_url, plan_item, ai_client)
            if selection is None or selection.selected_url in visited_urls:
                break
            visited_urls.add(selection.selected_url)
            nav_name = _infer_filename_from_url(selection.selected_url, plan_item.slug, "httpx")
            part = target_dir / f"{nav_name}.part"
            try:
                next_url, next_ct, next_cd = _stream_http_file(
                    client,
                    selection.selected_url,
                    part,
                    max_bytes=max_bytes,
                    retry_wait_seconds=retry_wait_seconds,
                    slug=plan_item.slug,
                    filename=nav_name,
                    on_progress=on_progress,
                )
            except CapacityOverflowError:
                raise
            except Exception:
                if part.exists():
                    part.unlink()
                break

            if not _is_html_payload(part, next_ct):
                return _save_non_html(part, next_url, next_ct, next_cd)
            cur_html = part.read_text(encoding="utf-8", errors="ignore")
            cur_url = next_url
            visited_urls.add(cur_url)
            if part.exists():
                part.unlink()

        # 兜底 1：交由 datahugger 解析学术仓库（Zenodo/Figshare/Dryad/Dataverse/OSF 等）
        dh_err_text = ""
        if not already_tried_datahugger:
            dh_runner = datahugger_fn or _default_datahugger_download
            try:
                dh_out = Path(
                    dh_runner(
                        resource=final_url,
                        output_dir=target_dir,
                        max_file_size=max_bytes,
                        proxy_url=proxy_url,
                    )
                )
                if dh_out.is_file():
                    return AcquireArtifact(
                        dataset_id=plan_item.dataset_id,
                        slug=plan_item.slug,
                        local_path=dh_out,
                        tool_used="datahugger",
                        branch_type="direct_download",
                    )
            except Exception as dh_exc:
                dh_err_text = str(dh_exc)

        # 兜底 2：关联论文的配套 GitHub 仓库 README 抓取预打包数据直链
        for repo_url in fallback_repo_urls or []:
            readme_hit = _fetch_repo_readme_data_link(repo_url, client)
            if readme_hit is None:
                continue
            fb_tool, fb_url = readme_hit
            fb_plan = plan_item.model_copy(
                update={"source_url": fb_url, "download_tool": fb_tool, "branch_type": "direct_download"}
            )
            try:
                return execute_direct_download(
                    fb_plan,
                    staging_dir,
                    proxy_cfg,
                    retry_wait_seconds=retry_wait_seconds,
                    max_bytes=max_bytes,
                    gdown_fn=gdown_fn,
                    hf_download_fn=hf_download_fn,
                    datahugger_fn=datahugger_fn,
                )
            except CapacityOverflowError:
                raise
            except Exception:
                continue

        # 兜底 3：公开时序预测基准库（HuggingFace Hub 动态目录树精确文件名匹配）
        if hf_benchmark_repos:
            hf_hit = _resolve_hf_benchmark_file(plan_item, client, list(hf_benchmark_repos))
            if hf_hit is not None:
                hf_url, hf_name = hf_hit
                part = target_dir / f"{hf_name}.part"
                try:
                    dl_url, dl_ct, dl_cd = _stream_http_file(
                        client,
                        hf_url,
                        part,
                        max_bytes=max_bytes,
                        retry_wait_seconds=retry_wait_seconds,
                        slug=plan_item.slug,
                        filename=hf_name,
                        on_progress=on_progress,
                    )
                    if not _is_html_payload(part, dl_ct):
                        final_dest = target_dir / hf_name
                        part.replace(final_dest)
                        return AcquireArtifact(
                            dataset_id=plan_item.dataset_id,
                            slug=plan_item.slug,
                            local_path=final_dest,
                            tool_used="httpx",
                            branch_type="direct_download",
                        )
                except CapacityOverflowError:
                    raise
                except Exception:
                    if part.exists():
                        part.unlink()

        detail_suffix = f": {dh_err_text}" if dh_err_text else ""
        raise AcquireError(f"链接返回 HTML 落地页且未解析到可下载数据集直链 ({final_url}){detail_suffix}")
    except httpx.TimeoutException as exc:
        raise AcquireTimeoutError(f"直接下载超时（重试 3 次失败）: {exc}") from exc
    except _RetryableHttpError as exc:
        raise AcquireTimeoutError(str(exc)) from exc
    finally:
        client.close()
        if part.exists():
            part.unlink()


def _matches_expected_ext(path: Path, expected_extensions: list[str]) -> bool:
    if not expected_extensions:
        return True
    name_low = path.name.lower()
    return any(name_low.endswith(ext.lower()) for ext in expected_extensions)


def verify_checkpoint(
    artifact: AcquireArtifact,
    expected_extensions: list[str],
) -> VerificationResult:
    path = artifact.local_path
    if not path.is_file():
        return VerificationResult(
            dataset_id=artifact.dataset_id,
            local_path=path,
            passed=False,
            failure_reason=f"检查点产物文件不存在: {path}",
        )

    size = path.stat().st_size
    if size <= 0:
        return VerificationResult(
            dataset_id=artifact.dataset_id,
            local_path=path,
            passed=False,
            file_size=0,
            failure_reason=f"检查点产物为 0 字节空文件: {path.name}",
        )

    if not _matches_expected_ext(path, expected_extensions):
        return VerificationResult(
            dataset_id=artifact.dataset_id,
            local_path=path,
            passed=False,
            file_size=size,
            failure_reason=f"文件后缀 {path.name} 不在预期白名单 {expected_extensions} 内",
        )

    with path.open("rb") as fh:
        head = fh.read(512).lstrip().lower()
    if any(head.startswith(prefix) for prefix in _HTML_PREFIXES):
        return VerificationResult(
            dataset_id=artifact.dataset_id,
            local_path=path,
            passed=False,
            file_size=size,
            failure_reason=f"文件 {path.name} 头部疑似 HTML 登录/错误拦截页，非真实数据集",
        )

    name_low = path.name.lower()
    if name_low.endswith(".zip"):
        try:
            with zipfile.ZipFile(path, "r") as zf:
                bad_member = zf.testzip()
                if bad_member is not None:
                    return VerificationResult(
                        dataset_id=artifact.dataset_id,
                        local_path=path,
                        passed=False,
                        file_size=size,
                        failure_reason=f"ZIP 压缩包成员损坏: {bad_member}",
                    )
        except zipfile.BadZipFile as exc:
            return VerificationResult(
                dataset_id=artifact.dataset_id,
                local_path=path,
                passed=False,
                file_size=size,
                failure_reason=f"ZIP 压缩包损坏无法打开: {exc}",
            )
    elif name_low.endswith(".tar.gz") or name_low.endswith(".tgz"):
        try:
            with tarfile.open(path, "r:gz") as tf:
                if not tf.getmembers():
                    return VerificationResult(
                        dataset_id=artifact.dataset_id,
                        local_path=path,
                        passed=False,
                        file_size=size,
                        failure_reason="tar.gz 压缩包内无任何成员文件",
                    )
        except (tarfile.TarError, OSError) as exc:
            return VerificationResult(
                dataset_id=artifact.dataset_id,
                local_path=path,
                passed=False,
                file_size=size,
                failure_reason=f"tar.gz 压缩包损坏无法解压: {exc}",
            )

    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)

    return VerificationResult(
        dataset_id=artifact.dataset_id,
        local_path=path,
        passed=True,
        file_size=size,
        sha256=digest.hexdigest(),
        failure_reason="",
    )


def _ensure_safe_relpath(raw_path: str, base_dir: Path, *, allow_dot: bool, field_name: str) -> Path:
    cleaned = raw_path.strip()
    if not cleaned:
        raise CommandSafetyError(f"{field_name} 不能为空")
    if _WIN_DRIVE_RE.match(cleaned) or cleaned.startswith(("/", "\\")):
        raise CommandSafetyError(f"{field_name} 禁止使用绝对路径或盘符路径: {cleaned}")
    parts = re.split(r"[/\\]+", cleaned)
    if ".." in parts:
        raise CommandSafetyError(f"{field_name} 禁止包含父级目录穿越 '..': {cleaned}")
    if not allow_dot and cleaned in (".", "./", ".\\"):
        raise CommandSafetyError(f"{field_name} 不能直接指向仓库根目录")
    resolved_base = base_dir.resolve()
    resolved_target = (resolved_base / cleaned).resolve()
    if not resolved_target.is_relative_to(resolved_base):
        raise CommandSafetyError(f"{field_name} 解析后越出仓库边界: {cleaned}")
    return resolved_target


class CommandSafetyGuard:
    @classmethod
    def validate(cls, plan: BuildCommandPlan, repo_dir: Path) -> list[list[str]]:
        repo_root = repo_dir.resolve()
        work_dir = _ensure_safe_relpath(
            plan.working_subdir, repo_root, allow_dot=True, field_name="working_subdir"
        )
        out_path = _ensure_safe_relpath(
            plan.expected_output_relpath, work_dir, allow_dot=False, field_name="expected_output_relpath"
        )
        if not out_path.is_relative_to(repo_root) or out_path == repo_root:
            raise CommandSafetyError(f"expected_output_relpath 越出仓库边界: {plan.expected_output_relpath}")

        parsed_commands: list[list[str]] = []
        for raw_cmd in plan.commands:
            cmd = raw_cmd.strip()
            if not cmd:
                raise CommandSafetyError("构建命令不能为空")
            for bad in _FORBIDDEN_SHELL_PATTERNS:
                if bad in cmd:
                    raise CommandSafetyError(f"构建命令包含被禁止的 Shell 控制符 {bad!r}: {cmd}")
            try:
                argv = shlex.split(cmd, posix=True)
            except ValueError as exc:
                raise CommandSafetyError(f"构建命令语法解析失败: {exc}") from exc
            if not argv:
                raise CommandSafetyError("构建命令解析结果为空")

            exe = argv[0].lower()
            if exe not in _ALLOWED_EXECUTABLES:
                raise CommandSafetyError(f"构建命令首词 {argv[0]!r} 不在白名单 {_ALLOWED_EXECUTABLES} 内")

            for token in argv[1:]:
                if exe in ("python", "python3") and token == "-c":
                    raise CommandSafetyError(f"禁止 Python 内联代码执行参数 '-c': {cmd}")
                candidates = [token]
                if "=" in token:
                    candidates.append(token.split("=", 1)[1])
                for item in candidates:
                    low = item.lower()
                    if low in _FORBIDDEN_TOKENS:
                        raise CommandSafetyError(f"构建命令包含高危词 {item!r}: {cmd}")
                    if ".." in re.split(r"[/\\]+", item):
                        raise CommandSafetyError(f"构建命令参数包含路径穿越 '..': {token}")
                    if _WIN_DRIVE_RE.match(item) or item.startswith(("/", "\\")):
                        raise CommandSafetyError(f"构建命令参数包含绝对路径或盘符: {token}")
            parsed_commands.append(argv)
        return parsed_commands


def _force_remove_tree(path: Path) -> None:
    def _on_exc(func: Callable[..., Any], target: str, _exc: BaseException) -> None:
        os.chmod(target, stat.S_IWRITE)
        func(target)

    if path.exists():
        shutil.rmtree(path, onexc=_on_exc)


def _collect_repo_context(repo_dir: Path) -> tuple[str, bool]:
    readme_text = ""
    rel_files: list[str] = []
    has_scripts = False
    for entry in sorted(repo_dir.rglob("*")):
        rel = entry.relative_to(repo_dir)
        if ".git" in rel.parts or len(rel.parts) > 3:
            continue
        if entry.is_file():
            rel_posix = rel.as_posix()
            rel_files.append(rel_posix)
            low_name = entry.name.lower()
            if low_name in ("readme.md", "readme.rst", "readme.txt") and not readme_text:
                readme_text = entry.read_text(encoding="utf-8", errors="ignore")[:8000]
            if entry.suffix.lower() in (".py", ".sh"):
                has_scripts = True
    has_guidance = bool(readme_text.strip()) or has_scripts
    tree_block = "\n".join(f"- {p}" for p in rel_files[:120])
    context = f"### 仓库文件列表（深度≤3）\n{tree_block}\n\n### README 内容\n{readme_text}"
    return context, has_guidance


def _clone_repository(source_url: str, repo_dir: Path, proxy_cfg: ProxyConfig | None) -> None:
    local_candidate = Path(source_url)
    if local_candidate.is_dir():
        src_repo: git.Repo | None = None
        try:
            src_repo = git.Repo(local_candidate)
            buf = io.BytesIO()
            src_repo.archive(buf, format="tar")
            buf.seek(0)
            repo_dir.mkdir(parents=True, exist_ok=True)
            with tarfile.open(fileobj=buf, mode="r:") as tf:
                tf.extractall(repo_dir, filter="data")
            return
        except (git.GitError, tarfile.TarError, OSError) as exc:
            raise AcquireError(f"本地 Git 仓库检出失败 ({source_url}): {exc}") from exc
        finally:
            if src_repo is not None:
                src_repo.close()

    git_env = dict(os.environ)
    if proxy_cfg is not None and proxy_cfg.enabled and source_url.startswith(("http://", "https://")):
        git_env["HTTP_PROXY"] = proxy_cfg.url
        git_env["HTTPS_PROXY"] = proxy_cfg.url

    repo: git.Repo | None = None
    try:
        repo = git.Repo.clone_from(source_url, str(repo_dir), env=git_env)
    except git.GitCommandError as exc:
        raise AcquireError(f"Git 仓库克隆失败 ({source_url}): {exc}") from exc
    finally:
        if repo is not None:
            repo.close()


def _extract_readme_data_link(repo_dir: Path) -> tuple[str, str] | None:
    readme_text = ""
    for cand in ("README.md", "readme.md", "README.rst", "README.txt"):
        fp = repo_dir / cand
        if fp.is_file():
            readme_text = fp.read_text(encoding="utf-8", errors="ignore")[:24000]
            break
    return _extract_readme_data_link_from_text(readme_text)


def execute_code_build(
    plan_item: BatchTaskPlanItem,
    staging_dir: Path,
    proxy_cfg: ProxyConfig | None,
    ai_client: StructuredAIClient,
    *,
    timeout_seconds: int = 600,
    python_executable: str | None = None,
    direct_downloader: Callable[..., AcquireArtifact] | None = None,
    max_bytes: int | None = None,
) -> AcquireArtifact:
    repo_dir = staging_dir / plan_item.slug / "repo"
    if repo_dir.exists():
        _force_remove_tree(repo_dir)
    repo_dir.parent.mkdir(parents=True, exist_ok=True)

    _clone_repository(plan_item.source_url, repo_dir, proxy_cfg)

    # 优先从仓库 README 提取现成数据直链（Zenodo / HuggingFace / Google Drive / 直链）
    readme_link = _extract_readme_data_link(repo_dir)
    if readme_link is not None:
        dl_tool, dl_url = readme_link
        dl_plan = plan_item.model_copy(
            update={
                "branch_type": "direct_download",
                "source_url": dl_url,
                "download_tool": dl_tool,
            }
        )
        try:
            if direct_downloader is not None:
                return direct_downloader(dl_plan, staging_dir, proxy_cfg)
            return execute_direct_download(dl_plan, staging_dir, proxy_cfg, max_bytes=max_bytes)
        except Exception:
            # README 直链尝试失败时优雅回退至仓库脚本构建
            pass

    repo_context, has_guidance = _collect_repo_context(repo_dir)
    if not has_guidance:
        raise AcquireError(f"仓库 {plan_item.source_url} 缺少 README.md 及构建脚本说明，无法安全构建")

    messages = [
        {"role": "system", "content": CODE_BUILD_SYSTEM_PROMPT},
        {
            "role": "user",
            "content": (
                f"目标数据集 slug: {plan_item.slug}\n"
                f"预期扩展名: {plan_item.expected_extensions}\n\n"
                f"{repo_context}"
            ),
        },
    ]
    build_plan = ai_client.create(
        response_model=BuildCommandPlan,
        messages=messages,
        max_retries=3,
        temperature=0.0,
    )
    argv_list = CommandSafetyGuard.validate(build_plan, repo_dir)

    work_dir = (repo_dir / build_plan.working_subdir).resolve()
    sandbox_env = {
        k: v
        for k, v in os.environ.items()
        if k.upper() in ("PATH", "SYSTEMROOT", "COMSPEC", "PATHEXT", "TEMP", "TMP", "HOME", "USERPROFILE")
    }
    sandbox_env["PYTHONUTF8"] = "1"
    if build_plan.requires_network and proxy_cfg is not None and proxy_cfg.enabled:
        sandbox_env["HTTP_PROXY"] = proxy_cfg.url
        sandbox_env["HTTPS_PROXY"] = proxy_cfg.url

    py_bin = resolve_builder_python(preferred_path=python_executable)
    for argv in argv_list:
        exec_argv = [py_bin, *argv[1:]] if argv[0].lower() in ("python", "python3") else list(argv)
        try:
            proc = subprocess.run(
                exec_argv,
                cwd=str(work_dir),
                env=sandbox_env,
                timeout=timeout_seconds,
                capture_output=True,
                text=True,
                check=False,
            )
        except PermissionError:
            if py_bin != sys.executable and argv[0].lower() in ("python", "python3"):
                exec_argv = [sys.executable, *argv[1:]]
                proc = subprocess.run(
                    exec_argv,
                    cwd=str(work_dir),
                    env=sandbox_env,
                    timeout=timeout_seconds,
                    capture_output=True,
                    text=True,
                    check=False,
                )
            else:
                raise
        except subprocess.TimeoutExpired as exc:
            raise AcquireTimeoutError(f"构建脚本执行超时（>{timeout_seconds}s）: {' '.join(argv)}") from exc
        if proc.returncode != 0:
            err_msg = (proc.stderr or proc.stdout or "").strip()[:500]
            raise AcquireError(f"构建脚本返回非 0 退出码 {proc.returncode}: {err_msg}")

    expected_output = (work_dir / build_plan.expected_output_relpath).resolve()
    if not expected_output.is_file():
        raise AcquireError(f"构建脚本未在预期产出路径生成文件: {build_plan.expected_output_relpath}")

    return AcquireArtifact(
        dataset_id=plan_item.dataset_id,
        slug=plan_item.slug,
        local_path=expected_output,
        tool_used="gitpython",
        branch_type="code_build",
    )
