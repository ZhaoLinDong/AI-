"""T8.1 学术落地页二跳解析（datahugger / UCI）、前置体积探测、受限站拦截与 ts_builder Conda 构建测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块 + 高风险获取链路加成（目标 16+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import shutil
import sys
import zipfile
from pathlib import Path
from typing import Any, TypeVar

import git
import httpx
import pytest
import respx
from pydantic import BaseModel

from pc_app.pipeline.acquirers import (
    AcquireArtifact,
    AcquireError,
    CapacityOverflowError,
    RestrictedSourceError,
    SizeProbeResult,
    execute_code_build,
    execute_direct_download,
    probe_remote_size,
    resolve_builder_python,
    verify_checkpoint,
)
from shared.config import ProxyConfig
from shared.schemas import BatchTaskPlanItem, BuildCommandPlan

T = TypeVar("T", bound=BaseModel)
PROXY = ProxyConfig(scheme="http", host="127.0.0.1", port=7897, enabled=True)


def _plan(
    *,
    dataset_id: int = 1,
    slug: str = "demo_ds",
    branch_type: str = "direct_download",
    source_url: str = "https://files.example.org/data.csv",
    download_tool: str = "httpx",
    expected_extensions: list[str] | None = None,
) -> BatchTaskPlanItem:
    return BatchTaskPlanItem(
        dataset_id=dataset_id,
        slug=slug,
        branch_type=branch_type,  # type: ignore[arg-type]
        source_url=source_url,
        download_tool=download_tool,  # type: ignore[arg-type]
        expected_extensions=expected_extensions or [".csv", ".zip", ".npz"],
        target_mirror_dir=f"/ts_dataset_mirror/datasets/{slug}/",
        plan_rationale="t81 test",
    )


def _make_zip_bytes() -> bytes:
    import io

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("electricity.csv", "ts,load\n2025-01-01,100.5\n")
    return buf.getvalue()


class _FakeAI:
    def __init__(self, reply: BuildCommandPlan) -> None:
        self.reply = reply
        self.calls = 0

    def create(
        self,
        *,
        response_model: type[T],
        messages: list[dict[str, str]],
        max_retries: int = 3,
        temperature: float = 0.0,
    ) -> T:
        self.calls += 1
        return response_model.model_validate(self.reply.model_dump())


def _create_git_repo(repo_dir: Path, files: dict[str, str]) -> Path:
    repo_dir.mkdir(parents=True, exist_ok=True)
    repo = git.Repo.init(repo_dir)
    for rel, content in files.items():
        fp = repo_dir / rel
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_text(content, encoding="utf-8")
    repo.index.add(list(files.keys()))
    actor = git.Actor("tester", "tester@local.test")
    repo.index.commit("init", author=actor, committer=actor)
    repo.close()
    return repo_dir


# ---------------------------------------------------------------------------
# 1. [正常输入] EP：Zenodo/datahugger、UCI zip 二跳、HEAD 体积探测、ts_builder 解析、README 成品优先
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t81_ep_001_probe_remote_size_reads_http_head_and_zenodo_api() -> None:
    """TC-T81-EP-001 [EP/正常输入] probe_remote_size 准确读取 HTTP HEAD Content-Length 与 Zenodo API 文件字节数。"""
    respx.head("https://files.example.org/etth1.csv").mock(
        return_value=httpx.Response(200, headers={"content-length": "2589657"})
    )
    r_http = probe_remote_size(_plan(source_url="https://files.example.org/etth1.csv"), PROXY)
    assert isinstance(r_http, SizeProbeResult)
    assert r_http.estimated_bytes == 2589657
    assert r_http.restricted_reason == ""

    respx.get("https://zenodo.org/api/records/5712933").mock(
        return_value=httpx.Response(
            200,
            json={
                "files": [
                    {"key": "showcase.zip", "size": 1_400_000_000, "links": {"self": "https://zenodo.org/api/records/5712933/files/showcase.zip/content"}},
                ]
            },
        )
    )
    r_zen = probe_remote_size(_plan(slug="satsm", source_url="https://zenodo.org/records/5712933", download_tool="datahugger"), PROXY)
    assert r_zen.estimated_bytes == 1_400_000_000
    assert r_zen.restricted_reason == ""


def test_tc_t81_ep_002_direct_download_datahugger_tool_fetches_academic_repo(tmp_path: Path) -> None:
    """TC-T81-EP-002 [EP/正常输入] download_tool='datahugger' 调用 datahugger 下载并校验真实压缩包。"""
    zip_bytes = _make_zip_bytes()
    seen: dict[str, Any] = {}

    def _fake_dh(*, resource: str, output_dir: Path, max_file_size: int | None, proxy_url: str | None) -> Path:
        seen.update({"resource": resource, "max_file_size": max_file_size, "proxy_url": proxy_url})
        out = output_dir / "showcase.zip"
        out.write_bytes(zip_bytes)
        return out

    item = _plan(slug="satsm", source_url="https://zenodo.org/records/5712933", download_tool="datahugger")
    art = execute_direct_download(item, tmp_path, PROXY, max_bytes=10_000_000, datahugger_fn=_fake_dh)
    assert art.tool_used == "datahugger"
    assert art.local_path.name == "showcase.zip"
    assert seen["max_file_size"] == 10_000_000
    assert seen["proxy_url"] == "http://127.0.0.1:7897"
    ver = verify_checkpoint(art, item.expected_extensions)
    assert ver.passed is True


@respx.mock
def test_tc_t81_ep_008_zenodo_doi_downloads_via_official_api_directly(tmp_path: Path) -> None:
    """TC-T81-EP-008 [EP/Zenodo DOI] https://doi.org/10.5281/zenodo.<id> 直接走 Zenodo 官方 API 流式下载。"""
    zip_bytes = _make_zip_bytes()
    respx.get("https://zenodo.org/api/records/20456375").mock(
        return_value=httpx.Response(
            200,
            json={
                "files": [
                    {
                        "key": "cybench.zip",
                        "size": len(zip_bytes),
                        "links": {"self": "https://zenodo.org/api/records/20456375/files/cybench.zip/content"},
                    }
                ]
            },
        )
    )
    respx.get("https://zenodo.org/api/records/20456375/files/cybench.zip/content").mock(
        return_value=httpx.Response(200, content=zip_bytes, headers={"content-type": "application/zip"})
    )

    item = _plan(slug="cy-bench", source_url="https://doi.org/10.5281/zenodo.20456375", download_tool="datahugger")
    art = execute_direct_download(item, tmp_path, PROXY, retry_wait_seconds=0.0)
    assert art.local_path.name == "cybench.zip"
    assert verify_checkpoint(art, [".csv", ".zip"]).passed is True


@respx.mock
def test_tc_t81_ep_003_uci_html_landing_page_auto_resolves_static_zip(tmp_path: Path) -> None:
    """TC-T81-EP-003 [EP/正常输入] UCI 落地页返回 HTML 时自动二跳提取 /static/public/<id>/*.zip 真实压缩包。"""
    zip_bytes = _make_zip_bytes()
    uci_html = '<html><body><a href="/static/public/321/electricityloaddiagrams20112014.zip">Download</a></body></html>'
    respx.get("https://dx.doi.org/10.24432/C58C86").mock(
        return_value=httpx.Response(
            302,
            headers={"location": "https://archive.ics.uci.edu/dataset/321/electricity"},
        )
    )
    respx.get("https://archive.ics.uci.edu/dataset/321/electricity").mock(
        return_value=httpx.Response(
            200,
            text=uci_html,
            headers={"content-type": "text/html; charset=utf-8"},
        )
    )
    respx.get("https://archive.ics.uci.edu/static/public/321/electricityloaddiagrams20112014.zip").mock(
        return_value=httpx.Response(200, content=zip_bytes, headers={"content-type": "application/zip"})
    )

    item = _plan(slug="electricity", source_url="https://dx.doi.org/10.24432/C58C86", download_tool="httpx")
    art = execute_direct_download(item, tmp_path, PROXY, retry_wait_seconds=0.0)
    assert art.local_path.name == "electricityloaddiagrams20112014.zip"
    ver = verify_checkpoint(art, [".csv", ".zip"])
    assert ver.passed is True


def test_tc_t81_ep_004_code_build_prefers_readme_direct_link_over_running_script(tmp_path: Path) -> None:
    """TC-T81-EP-004 [EP/正常输入] code_build 仓库 README 含成品数据直链时优先直接下载成品，跳过跑老脚本。"""
    src_repo = _create_git_repo(
        tmp_path / "src_repo",
        {
            "README.md": "# Traffic Dataset\nPreprocessed data: https://zenodo.org/records/1234567\n",
            "scripts/build.py": "raise RuntimeError('should not execute script when README has direct data link')\n",
        },
    )
    fake_ai = _FakeAI(BuildCommandPlan(working_subdir=".", commands=["python scripts/build.py"], expected_output_relpath="out.csv"))

    def _fake_dl(plan_item: BatchTaskPlanItem, staging_dir: Path, _proxy: Any) -> AcquireArtifact:
        out = staging_dir / plan_item.slug / "traffic.zip"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(_make_zip_bytes())
        return AcquireArtifact(dataset_id=plan_item.dataset_id, slug=plan_item.slug, local_path=out, tool_used="datahugger", branch_type="direct_download")

    item = _plan(slug="traffic_repo", branch_type="code_build", source_url=str(src_repo), download_tool="gitpython")
    art = execute_code_build(item, tmp_path / "staging", PROXY, fake_ai, direct_downloader=_fake_dl)
    assert art.local_path.name == "traffic.zip"
    assert fake_ai.calls == 0  # 未消耗 AI 也不跑老脚本


def test_tc_t81_ep_005_resolve_builder_python_prefers_configured_conda_env(tmp_path: Path) -> None:
    """TC-T81-EP-005 [EP/正常输入] resolve_builder_python 存在专用 Conda 解释器时优先返回，否则回退 sys.executable。"""
    fake_py = tmp_path / "python.exe"
    fake_py.write_bytes(b"exe")
    assert resolve_builder_python(preferred_path=fake_py) == str(fake_py)
    assert resolve_builder_python(preferred_path=tmp_path / "missing.exe", check_default_conda=False) == sys.executable


# ---------------------------------------------------------------------------
# 2. [信息缺失] EP：上游无 Content-Length 返回 None；无 README 成品链回退脚本构建
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t81_ep_006_probe_without_content_length_returns_none_not_fabricated() -> None:
    """TC-T81-EP-006 [EP/信息缺失] 上游 HEAD 无 Content-Length 时如实返回 estimated_bytes=None 绝不编造。"""
    respx.head("https://files.example.org/stream.csv").mock(return_value=httpx.Response(200))
    res = probe_remote_size(_plan(source_url="https://files.example.org/stream.csv"), PROXY)
    assert res.estimated_bytes is None
    assert res.restricted_reason == ""


def test_tc_t81_ep_007_code_build_without_readme_link_runs_script_with_builder_python(tmp_path: Path) -> None:
    """TC-T81-EP-007 [EP/信息缺失] README 无成品数据链时，使用指定构建解释器运行脚本并产出数据文件。"""
    src_repo = _create_git_repo(
        tmp_path / "src_build",
        {
            "README.md": "Run `python make_data.py` to generate output/series.csv.",
            "make_data.py": (
                "from pathlib import Path\n"
                "Path('output').mkdir(exist_ok=True)\n"
                "Path('output/series.csv').write_text('ts,v\\n2025-01-01,42\\n', encoding='utf-8')\n"
            ),
        },
    )
    fake_ai = _FakeAI(BuildCommandPlan(working_subdir=".", commands=["python make_data.py"], expected_output_relpath="output/series.csv"))
    item = _plan(slug="gen_ds", branch_type="code_build", source_url=str(src_repo), download_tool="gitpython")
    art = execute_code_build(item, tmp_path / "staging", PROXY, fake_ai, python_executable=sys.executable)
    assert art.local_path.is_file()
    assert art.branch_type == "code_build"
    assert fake_ai.calls == 1


# ---------------------------------------------------------------------------
# 3. [信息矛盾 & 边界 BVA] PhysioNet 受限拦截、流式超 max_bytes 中止、BVA 恰好等于 max_bytes 放行
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "restricted_url",
    [
        "https://physionet.org/content/eicu-crd/2.0/",
        "https://physionet.org/content/mimiciv/1.0/",
        "https://www.kaggle.com/datasets/philiphyde1/time-series-supply-chain-dataset",
    ],
)
def test_tc_t81_dt_001_physionet_restricted_domain_blocked_early(tmp_path: Path, restricted_url: str) -> None:
    """TC-T81-DT-001 [DT/信息矛盾] PhysioNet 等实名登录受限库前置即拦截，给出清晰原因而不报 .0 后缀错。"""
    item = _plan(slug="eicu", source_url=restricted_url)
    probe = probe_remote_size(item, PROXY)
    assert "受限" in probe.restricted_reason or "登录" in probe.restricted_reason

    with pytest.raises(RestrictedSourceError, match="受限|登录"):
        execute_direct_download(item, tmp_path, PROXY, retry_wait_seconds=0.0)


@respx.mock
def test_tc_t81_bva_001_streaming_download_capacity_boundary_exact_vs_overflow(tmp_path: Path) -> None:
    """TC-T81-BVA-001 [BVA/边界值] 实测体积 == max_bytes 放行；实测体积 == max_bytes + 1 立即中止并删 .part 抛 CapacityOverflowError。"""
    exact_payload = b"ts,v\n" + b"1,2\n" * 20  # 85 bytes
    respx.get("https://files.example.org/exact.csv").mock(return_value=httpx.Response(200, content=exact_payload))
    art = execute_direct_download(
        _plan(slug="exact_ds", source_url="https://files.example.org/exact.csv"),
        tmp_path,
        PROXY,
        max_bytes=len(exact_payload),
        retry_wait_seconds=0.0,
    )
    assert art.local_path.stat().st_size == len(exact_payload)

    over_payload = exact_payload + b"x"
    respx.get("https://files.example.org/over.csv").mock(return_value=httpx.Response(200, content=over_payload))
    with pytest.raises(CapacityOverflowError, match="80 GB|容量|上限"):
        execute_direct_download(
            _plan(slug="over_ds", source_url="https://files.example.org/over.csv"),
            tmp_path,
            PROXY,
            max_bytes=len(exact_payload),
            retry_wait_seconds=0.0,
        )
    assert not list((tmp_path / "over_ds").glob("*.part"))


# ---------------------------------------------------------------------------
# 4. [异常输出] EG：HTML 页无任何数据直链、datahugger 返回空目录或抛异常
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t81_eg_001_html_page_without_data_links_raises_clear_acquire_error(tmp_path: Path) -> None:
    """TC-T81-EG-001 [EG/异常输出] HTML 落地页不含可下载数据文件且 datahugger 不支持时，报错并清理临时文件。"""
    respx.get("https://portal.example.org/no-files").mock(
        return_value=httpx.Response(200, text="<html><body>No download links here</body></html>", headers={"content-type": "text/html"})
    )

    def _unsupported_dh(**_kwargs: Any) -> Path:
        raise AcquireError("Repository not supported")

    with pytest.raises(AcquireError, match="HTML|直链|解析"):
        execute_direct_download(
            _plan(slug="nofiles", source_url="https://portal.example.org/no-files"),
            tmp_path,
            PROXY,
            retry_wait_seconds=0.0,
            datahugger_fn=_unsupported_dh,
        )


def test_tc_t81_eg_002_datahugger_empty_output_raises_acquire_error(tmp_path: Path) -> None:
    """TC-T81-EG-002 [EG/异常输出] datahugger 回调抛出异常或返回不存在文件时明确抛 AcquireError。"""
    def _empty_dh(*, resource: str, output_dir: Path, max_file_size: int | None, proxy_url: str | None) -> Path:
        return output_dir / "nonexistent.zip"

    with pytest.raises(AcquireError):
        execute_direct_download(
            _plan(slug="dh_empty", source_url="https://zenodo.org/records/1", download_tool="datahugger"),
            tmp_path,
            PROXY,
            datahugger_fn=_empty_dh,
        )


# ---------------------------------------------------------------------------
# 5. [服务超时] ST：HEAD 探测超时优雅回退为 estimated_bytes=None，不崩溃
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t81_st_001_probe_head_timeout_degrades_gracefully_to_unknown_size() -> None:
    """TC-T81-ST-001 [ST/服务超时] 模拟范围：respx 模拟 HEAD 超时→probe_remote_size 降级返回 None 不阻断主流程。"""
    respx.head("https://slow.example.org/data.csv").mock(side_effect=httpx.ReadTimeout("head timeout"))
    res = probe_remote_size(_plan(source_url="https://slow.example.org/data.csv"), PROXY)
    assert res.estimated_bytes is None
    assert res.restricted_reason == ""
