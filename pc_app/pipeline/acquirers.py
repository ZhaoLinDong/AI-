from __future__ import annotations

import hashlib
import io
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path
from typing import Any, Callable, Literal
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup
import gdown
import git
import httpx
from huggingface_hub import snapshot_download
from pydantic import BaseModel
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_fixed

from pc_app.pipeline.ai_extractor import StructuredAIClient
from shared.config import DEFAULT_BUILDER_PYTHON, HttpClientFactory, ProxyConfig
from shared.schemas import BatchTaskPlanItem, BuildCommandPlan

_HTML_PREFIXES = (b"<!doctype html", b"<html", b"<head", b"<body")
_DATA_EXTENSIONS = (".zip", ".tar.gz", ".tgz", ".csv", ".parquet", ".npz", ".npy", ".h5", ".hdf5", ".xlsx", ".gz", ".7z", ".ts")
_RESTRICTED_DOMAINS: dict[str, str] = {
    "physionet.org": "该链接为受限实名医学库（PhysioNet），需实名认证并签协议登录后人工获取，无法匿名自动下载",
    "kaggle.com": "该链接为 Kaggle 平台受限数据集，需登录账号或配置 Kaggle API Token 后人工获取，无法匿名自动下载",
}
_ZENODO_RECORD_RE = re.compile(r"zenodo\.org/records?/(\d+)", re.IGNORECASE)
_UCI_ZIP_RE = re.compile(r"/static/public/\d+/[^\s\"'<>]+\.zip", re.IGNORECASE)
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


def _resolve_html_download_link(html_text: str, final_url: str) -> str | None:
    uci_match = _UCI_ZIP_RE.search(html_text)
    if uci_match:
        return urljoin(final_url, uci_match.group(0))

    soup = BeautifulSoup(html_text, "lxml")
    for anchor in soup.find_all("a", href=True):
        href = str(anchor["href"]).strip()
        if not href or href.startswith(("#", "javascript:", "mailto:")):
            continue
        abs_url = urljoin(final_url, href)
        path_low = urlparse(abs_url).path.lower()
        if any(path_low.endswith(ext) for ext in _DATA_EXTENSIONS):
            return abs_url
    return None


def _stream_http_file(
    client: httpx.Client,
    url: str,
    part: Path,
    *,
    max_bytes: int | None,
    retry_wait_seconds: float,
) -> tuple[str, str]:
    retrying = Retrying(
        stop=stop_after_attempt(3),
        wait=wait_fixed(retry_wait_seconds),
        retry=retry_if_exception_type((httpx.TimeoutException, _RetryableHttpError)),
        reraise=True,
    )
    final_url = url
    content_type = ""
    for attempt in retrying:
        with attempt:
            with client.stream("GET", url) as resp:
                if resp.status_code in (429, 502, 503, 504):
                    raise _RetryableHttpError(f"下载源瞬时故障 HTTP {resp.status_code}")
                if resp.status_code >= 400:
                    raise AcquireError(f"直接下载失败 HTTP {resp.status_code}: {url}")
                final_url = str(resp.url)
                final_restricted = _check_restricted_source(final_url)
                if final_restricted:
                    raise RestrictedSourceError(final_restricted)
                content_type = (resp.headers.get("content-type") or "").lower()
                clen = resp.headers.get("content-length")
                if max_bytes is not None and clen and clen.isdigit() and int(clen) > max_bytes:
                    raise CapacityOverflowError(f"目标文件体积 {int(clen)} B 超过当前批次容量上限 {max_bytes} B")
                received = 0
                with part.open("wb") as fh:
                    for chunk in resp.iter_bytes():
                        received += len(chunk)
                        if max_bytes is not None and received > max_bytes:
                            raise CapacityOverflowError(f"流式下载体积已超过当前批次容量上限（80 GB 门控，限制 {max_bytes} B）")
                        fh.write(chunk)
    return final_url, content_type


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
) -> AcquireArtifact:
    restricted = _check_restricted_source(plan_item.source_url)
    if restricted:
        raise RestrictedSourceError(restricted)

    target_dir = staging_dir / plan_item.slug
    target_dir.mkdir(parents=True, exist_ok=True)
    proxy_url = proxy_cfg.url if proxy_cfg is not None else None

    if plan_item.download_tool == "datahugger":
        runner = datahugger_fn or _default_datahugger_download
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

    if plan_item.download_tool == "gdown":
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

    dest = target_dir / _infer_filename(plan_item)
    part = target_dir / f"{dest.name}.part"
    client = HttpClientFactory.build_client("overseas", proxy_cfg=proxy_cfg)
    try:
        final_url, content_type = _stream_http_file(
            client,
            plan_item.source_url,
            part,
            max_bytes=max_bytes,
            retry_wait_seconds=retry_wait_seconds,
        )
        head = part.read_bytes()[:512].lstrip().lower() if part.is_file() else b""
        is_html = ("text/html" in content_type) or any(head.startswith(p) for p in _HTML_PREFIXES)
        if is_html:
            html_text = part.read_text(encoding="utf-8", errors="ignore")
            if part.exists():
                part.unlink()
            resolved_file_url = _resolve_html_download_link(html_text, final_url)
            if resolved_file_url:
                dest = target_dir / _infer_filename_from_url(resolved_file_url, plan_item.slug, "httpx")
                part = target_dir / f"{dest.name}.part"
                _stream_http_file(
                    client,
                    resolved_file_url,
                    part,
                    max_bytes=max_bytes,
                    retry_wait_seconds=retry_wait_seconds,
                )
                part.replace(dest)
                return AcquireArtifact(
                    dataset_id=plan_item.dataset_id,
                    slug=plan_item.slug,
                    local_path=dest,
                    tool_used="httpx",
                    branch_type="direct_download",
                )

            # 无直接数据链接时尝试交由 datahugger 解析学术仓库（Zenodo/Figshare/Dryad/Dataverse/OSF 等）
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
                raise AcquireError(f"链接返回 HTML 落地页且未解析到可下载数据集直链 ({final_url}): {dh_exc}") from dh_exc
            raise AcquireError(f"链接返回 HTML 落地页且未解析到可下载数据集直链: {final_url}")

        part.replace(dest)
        return AcquireArtifact(
            dataset_id=plan_item.dataset_id,
            slug=plan_item.slug,
            local_path=dest,
            tool_used="httpx",
            branch_type="direct_download",
        )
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
            readme_text = fp.read_text(encoding="utf-8", errors="ignore")[:16000]
            break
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
