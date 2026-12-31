"""增强静态 HTML 落地页解析（datahugger 回退 + UCI API + 语义下载按钮 + 2 跳零幻觉 AI 选址）与论文仓库/HF 公开基准兜底测试（ISO/IEC/IEEE 29119-3 / 29119-4）。

覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import io
import tarfile
import zipfile
from pathlib import Path
from typing import Any, TypeVar

import httpx
import pytest
import respx
from pydantic import BaseModel

import pc_app.pipeline.acquirers as acq_mod
from pc_app.pipeline.acquirers import AcquireError, execute_direct_download, verify_checkpoint
from shared.config import ProxyConfig
from shared.schemas import BatchTaskPlanItem

T = TypeVar("T", bound=BaseModel)
PROXY = ProxyConfig(scheme="http", host="127.0.0.1", port=7897, enabled=True)


def _make_zip_bytes() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("series.csv", "ts,val\n2025-01-01,1.2\n2025-01-02,3.4\n")
    return buf.getvalue()


def _make_targz_bytes() -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        payload = b"ts,val\n2024-01-01,10.0\n"
        info = tarfile.TarInfo("gsod.csv")
        info.size = len(payload)
        tf.addfile(info, io.BytesIO(payload))
    return buf.getvalue()


def _plan(
    *,
    dataset_id: int = 1,
    slug: str = "demo",
    source_url: str = "https://example.org/page",
    download_tool: str = "httpx",
    expected_extensions: list[str] | None = None,
) -> BatchTaskPlanItem:
    return BatchTaskPlanItem(
        dataset_id=dataset_id,
        slug=slug,
        branch_type="direct_download",
        source_url=source_url,
        download_tool=download_tool,  # type: ignore[arg-type]
        expected_extensions=expected_extensions
        or [".csv", ".zip", ".tar.gz", ".xlsx", ".xls", ".txt", ".json", ".parquet"],
        target_mirror_dir=f"/ts_dataset_mirror/datasets/{slug}/",
        plan_rationale="html fallback test",
    )


class _ScriptedAI:
    def __init__(self, responses: list[Any]) -> None:
        self._responses = list(responses)
        self.calls: list[list[dict[str, str]]] = []

    def create(
        self,
        *,
        response_model: type[T],
        messages: list[dict[str, str]],
        max_retries: int = 3,
        temperature: float = 0.0,
    ) -> T:
        self.calls.append(list(messages))
        nxt = self._responses.pop(0)
        if isinstance(nxt, BaseException):
            raise nxt
        return response_model.model_validate(nxt)


# ---------------------------------------------------------------------------
# 1. [正常输入] EP：datahugger 不支持 DOI 自动回退 httpx+UCI、UCI API、语义下载按钮、2 跳 AI 选址
# ---------------------------------------------------------------------------


@respx.mock
def test_incident_noaa_station_is_not_global_dataset(tmp_path: Path) -> None:
    url = "https://www.ncei.noaa.gov/data/global-summary-of-the-day/access/2024/"
    respx.get(url).respond(200, html='<a href="00826099999.csv">station</a><a href="01001099999.csv">station</a>')
    station = respx.get(url + "00826099999.csv").respond(200, content=b"STATION,DATE")
    with pytest.raises(AcquireError, match="站点"):
        execute_direct_download(_plan(source_url=url), tmp_path, PROXY)
    assert not station.called


@respx.mock
def test_incident_zenodo_timeout_is_bounded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def unexpected(**kwargs: Any) -> Path:
        pytest.fail("Zenodo 超时后不应进入无超时限制的下载器")

    monkeypatch.setattr(acq_mod, "_default_datahugger_download", unexpected)
    respx.get("https://zenodo.org/api/records/5712933").mock(side_effect=httpx.ReadTimeout("timeout"))
    item = _plan(source_url="https://zenodo.org/records/5712933", download_tool="datahugger")
    with pytest.raises(acq_mod.AcquireTimeoutError, match="Zenodo"):
        execute_direct_download(item, tmp_path, PROXY, retry_wait_seconds=0)


@respx.mock
def test_tc_html_ep_001_datahugger_unsupported_protocol_falls_back_to_httpx_uci_resolver(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """TC-HTML-EP-001 [EP/正常输入] datahugger 不支持 UCI DOI 时自动回退 httpx 跟随 302 并解析 UCI .zip。"""
    def _unsupported_dh(**_kw: Any) -> Path:
        raise AcquireError("Data protocol for 10.24432/C58C86 not found.")

    monkeypatch.setattr(acq_mod, "_default_datahugger_download", _unsupported_dh)

    zip_bytes = _make_zip_bytes()
    respx.get("https://dx.doi.org/10.24432/C58C86").mock(
        return_value=httpx.Response(302, headers={"location": "https://archive.ics.uci.edu/dataset/321/electricity"})
    )
    respx.get("https://archive.ics.uci.edu/dataset/321/electricity").mock(
        return_value=httpx.Response(
            200,
            text='<html><body><a href="/static/public/321/electricityloaddiagrams20112014.zip">Download</a></body></html>',
            headers={"content-type": "text/html"},
        )
    )
    respx.get("https://archive.ics.uci.edu/static/public/321/electricityloaddiagrams20112014.zip").mock(
        return_value=httpx.Response(200, content=zip_bytes, headers={"content-type": "application/zip"})
    )

    item = _plan(slug="electricity", source_url="https://dx.doi.org/10.24432/C58C86", download_tool="datahugger")
    art = execute_direct_download(item, tmp_path, PROXY, retry_wait_seconds=0.0)
    assert art.local_path.name == "electricityloaddiagrams20112014.zip"
    assert verify_checkpoint(art, item.expected_extensions).passed is True


@respx.mock
def test_tc_html_ep_002_uci_official_api_fallback_when_html_is_js_shell(tmp_path: Path) -> None:
    """TC-HTML-EP-002 [EP/正常输入] UCI HTML 为空壳 JS 页时自动调用 UCI 官方 API 取得 data_url 压缩包。"""
    zip_bytes = _make_zip_bytes()
    respx.get("https://archive.ics.uci.edu/dataset/502/online+retail+ii").mock(
        return_value=httpx.Response(200, text="<!DOCTYPE html><html><body><div id='app'></div></body></html>", headers={"content-type": "text/html"})
    )
    respx.get("https://archive.ics.uci.edu/api/dataset", params={"id": "502"}).mock(
        return_value=httpx.Response(
            200,
            json={"data": {"data_url": "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"}},
        )
    )
    respx.get("https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip").mock(
        return_value=httpx.Response(200, content=zip_bytes, headers={"content-type": "application/zip"})
    )

    item = _plan(slug="online-retail-ii", source_url="https://archive.ics.uci.edu/dataset/502/online+retail+ii")
    art = execute_direct_download(item, tmp_path, PROXY, retry_wait_seconds=0.0)
    assert art.local_path.name == "online+retail+ii.zip"
    assert verify_checkpoint(art, item.expected_extensions).passed is True


@respx.mock
def test_tc_html_ep_003_semantic_download_button_without_extension_and_content_disposition(tmp_path: Path) -> None:
    """TC-HTML-EP-003 [EP/正常输入] 无后缀语义下载按钮经 HEAD 探测 Content-Disposition 识别真实文件名并落盘。"""
    zip_bytes = _make_zip_bytes()
    html = '<html><body><h1>JOLTS</h1><a href="/export?series=jolts" download>Download Data</a></body></html>'
    respx.get("https://www.bls.gov/jlt/data.htm").mock(
        return_value=httpx.Response(200, text=html, headers={"content-type": "text/html"})
    )
    respx.head("https://www.bls.gov/export?series=jolts").mock(
        return_value=httpx.Response(
            200,
            headers={
                "content-type": "application/zip",
                "content-disposition": 'attachment; filename="bls_jolts_2025.zip"',
            },
        )
    )
    respx.get("https://www.bls.gov/export?series=jolts").mock(
        return_value=httpx.Response(
            200,
            content=zip_bytes,
            headers={
                "content-type": "application/zip",
                "content-disposition": 'attachment; filename="bls_jolts_2025.zip"',
            },
        )
    )

    item = _plan(slug="bls-jolts", source_url="https://www.bls.gov/jlt/data.htm")
    art = execute_direct_download(item, tmp_path, PROXY, retry_wait_seconds=0.0)
    assert art.local_path.name == "bls_jolts_2025.zip"
    assert verify_checkpoint(art, item.expected_extensions).passed is True


@respx.mock
def test_tc_html_ep_004_ai_two_hop_html_navigation_resolves_directory_listing(tmp_path: Path) -> None:
    """TC-HTML-EP-004 [EP/正常输入] NOAA 目录列表页经独立 AI 选址 2 跳跟进子目录并下载 .tar.gz 归档。"""
    tgz_bytes = _make_targz_bytes()
    root_html = '<html><body><a href="2023/">2023/</a><a href="2024/">2024/</a></body></html>'
    sub_html = '<html><body><a href="gsod_2024.tar.gz">gsod_2024.tar.gz</a></body></html>'
    respx.get("https://www.ncei.noaa.gov/data/gsod/access/").mock(
        return_value=httpx.Response(200, text=root_html, headers={"content-type": "text/html"})
    )
    respx.get("https://www.ncei.noaa.gov/data/gsod/access/2024/").mock(
        return_value=httpx.Response(200, text=sub_html, headers={"content-type": "text/html"})
    )
    respx.get("https://www.ncei.noaa.gov/data/gsod/access/2024/gsod_2024.tar.gz").mock(
        return_value=httpx.Response(200, content=tgz_bytes, headers={"content-type": "application/gzip"})
    )

    ai = _ScriptedAI(
        [
            {
                "selected_url": "https://www.ncei.noaa.gov/data/gsod/access/2024/",
                "action": "follow_page",
                "rationale": "进入最新 2024 数据目录",
            }
        ]
    )
    item = _plan(slug="gsod", source_url="https://www.ncei.noaa.gov/data/gsod/access/")
    art = execute_direct_download(item, tmp_path, PROXY, ai_client=ai, retry_wait_seconds=0.0)
    assert art.local_path.name == "gsod_2024.tar.gz"
    assert len(ai.calls) == 1 and len(ai.calls[0]) == 2  # 独立零历史会话
    assert verify_checkpoint(art, item.expected_extensions).passed is True


# ---------------------------------------------------------------------------
# 2. [异常输出 & 边界] EG / BVA：AI 幻觉 URL 严格拦截 + 最多 2 跳防死循环
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_html_eg_001_ai_hallucinated_url_outside_html_candidates_strictly_rejected(tmp_path: Path) -> None:
    """TC-HTML-EG-001 [EG/异常输出] AI 编造页面白名单之外的 URL 被代码门禁 100% 拦截，绝不发起请求。"""
    respx.get("https://portal.example.org/home").mock(
        return_value=httpx.Response(200, text='<html><body><a href="/about">About</a></body></html>', headers={"content-type": "text/html"})
    )
    ai = _ScriptedAI(
        [
            {
                "selected_url": "https://invented-mirror.org/fake.zip",
                "action": "download_file",
                "rationale": "hallucinated",
            }
        ]
    )

    def _fail_dh(**_kw: Any) -> Path:
        raise AcquireError("not supported")

    item = _plan(slug="portal", source_url="https://portal.example.org/home")
    with pytest.raises(AcquireError):
        execute_direct_download(item, tmp_path, PROXY, ai_client=ai, datahugger_fn=_fail_dh, retry_wait_seconds=0.0)


@respx.mock
def test_tc_html_bva_001_ai_hop_limit_stops_after_2_hops_no_infinite_loop(tmp_path: Path) -> None:
    """TC-HTML-BVA-001 [BVA/边界] 多层套娃 HTML 页最多跟进 2 跳且访问集合去重防环，绝不死循环。"""
    respx.get("https://loop.example.org/p1").mock(
        return_value=httpx.Response(200, text='<html><body><a href="/p2">Next 2</a></body></html>', headers={"content-type": "text/html"})
    )
    respx.get("https://loop.example.org/p2").mock(
        return_value=httpx.Response(200, text='<html><body><a href="/p3">Next 3</a></body></html>', headers={"content-type": "text/html"})
    )
    respx.get("https://loop.example.org/p3").mock(
        return_value=httpx.Response(200, text='<html><body><a href="/p1">Back</a></body></html>', headers={"content-type": "text/html"})
    )
    ai = _ScriptedAI(
        [
            {"selected_url": "https://loop.example.org/p2", "action": "follow_page", "rationale": "hop 1"},
            {"selected_url": "https://loop.example.org/p3", "action": "follow_page", "rationale": "hop 2"},
        ]
    )

    def _fail_dh(**_kw: Any) -> Path:
        raise AcquireError("not supported")

    item = _plan(slug="loopy", source_url="https://loop.example.org/p1")
    with pytest.raises(AcquireError):
        execute_direct_download(item, tmp_path, PROXY, ai_client=ai, datahugger_fn=_fail_dh, retry_wait_seconds=0.0)
    assert len(ai.calls) <= 2


# ---------------------------------------------------------------------------
# 3. [兜底通道] EP / DT：关联论文 GitHub 仓库 README 兜底 + HF 公开基准库精准文件名匹配
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_html_ep_005_paper_repo_readme_fallback_downloads_when_primary_html_fails(tmp_path: Path) -> None:
    """TC-HTML-EP-005 [EP/论文仓库兜底] 原链为无直链 HTML 仪表盘时，自动拉取关联论文 repo_url 的 README 抓取直链并下载。"""
    zip_bytes = _make_zip_bytes()
    respx.get("https://gis.cdc.gov/dashboard.html").mock(
        return_value=httpx.Response(200, text="<html><body>Interactive Dashboard</body></html>", headers={"content-type": "text/html"})
    )
    respx.get("https://raw.githubusercontent.com/ts-lab/ili-paper/HEAD/README.md").mock(
        return_value=httpx.Response(
            200,
            text="# Paper Repo\nDownload preprocessed dataset: https://files.example.org/ili_clean.zip\n",
        )
    )
    respx.get("https://files.example.org/ili_clean.zip").mock(
        return_value=httpx.Response(200, content=zip_bytes, headers={"content-type": "application/zip"})
    )

    def _fail_dh(**_kw: Any) -> Path:
        raise AcquireError("not supported")

    item = _plan(slug="ili", source_url="https://gis.cdc.gov/dashboard.html")
    art = execute_direct_download(
        item,
        tmp_path,
        PROXY,
        datahugger_fn=_fail_dh,
        fallback_repo_urls=["https://github.com/ts-lab/ili-paper"],
        retry_wait_seconds=0.0,
    )
    assert art.local_path.name == "ili_clean.zip"
    assert verify_checkpoint(art, item.expected_extensions).passed is True


@respx.mock
def test_tc_html_ep_006_hf_public_benchmark_fallback_matches_normalized_filename(tmp_path: Path) -> None:
    """TC-HTML-EP-006 [EP/HF基准兜底] 原链 HTML 失败时查 HF 公开基准库目录树精准匹配归一化文件名并拉取。"""
    csv_bytes = b"date,0,1,OT\n2020-01-01,0.7,0.8,0.9\n"
    respx.get("https://pems.dot.ca.gov/").mock(
        return_value=httpx.Response(200, text="<html><body>PeMS Portal</body></html>", headers={"content-type": "text/html"})
    )
    respx.get("https://huggingface.co/api/datasets/thuml/Time-Series-Library/tree/main", params={"recursive": "true"}).mock(
        return_value=httpx.Response(
            200,
            json=[
                {"type": "file", "path": "exchange_rate/exchange_rate.csv", "size": len(csv_bytes)},
                {"type": "file", "path": "weather/weather.csv", "size": 999},
            ],
        )
    )
    respx.get("https://huggingface.co/datasets/thuml/Time-Series-Library/resolve/main/exchange_rate/exchange_rate.csv").mock(
        return_value=httpx.Response(200, content=csv_bytes, headers={"content-type": "text/csv"})
    )

    def _fail_dh(**_kw: Any) -> Path:
        raise AcquireError("not supported")

    item = _plan(slug="exchange-rate", source_url="https://pems.dot.ca.gov/")
    art = execute_direct_download(
        item,
        tmp_path,
        PROXY,
        datahugger_fn=_fail_dh,
        hf_benchmark_repos=["thuml/Time-Series-Library"],
        retry_wait_seconds=0.0,
    )
    assert art.local_path.name == "exchange_rate.csv"
    assert verify_checkpoint(art, item.expected_extensions).passed is True


@respx.mock
def test_tc_html_dt_001_hf_fallback_does_not_mismatch_unrelated_dataset_name(tmp_path: Path) -> None:
    """TC-HTML-DT-001 [DT/防张冠李戴] HF 公开基准库无精确归一化文件名匹配时绝不误下其他数据集。"""
    respx.get("https://portal.example.org/custom").mock(
        return_value=httpx.Response(200, text="<html><body>Custom</body></html>", headers={"content-type": "text/html"})
    )
    respx.get("https://huggingface.co/api/datasets/thuml/Time-Series-Library/tree/main", params={"recursive": "true"}).mock(
        return_value=httpx.Response(200, json=[{"type": "file", "path": "weather/weather.csv", "size": 500}])
    )

    def _fail_dh(**_kw: Any) -> Path:
        raise AcquireError("not supported")

    item = _plan(slug="totally-unrelated-custom-ds", source_url="https://portal.example.org/custom")
    with pytest.raises(AcquireError):
        execute_direct_download(
            item,
            tmp_path,
            PROXY,
            datahugger_fn=_fail_dh,
            hf_benchmark_repos=["thuml/Time-Series-Library"],
            retry_wait_seconds=0.0,
        )


@respx.mock
def test_tc_html_st_001_ai_and_hf_fallback_timeouts_degrade_cleanly(tmp_path: Path) -> None:
    """TC-HTML-ST-001 [ST/服务超时] 模拟范围：respx 模拟 README/HF 超时 + FakeAI 抛 TimeoutError→优雅降级抛 AcquireError 不崩溃。"""
    respx.get("https://portal.example.org/empty").mock(
        return_value=httpx.Response(200, text='<html><body><a href="/sub">Sub</a></body></html>', headers={"content-type": "text/html"})
    )
    respx.get("https://raw.githubusercontent.com/org/repo/HEAD/README.md").mock(side_effect=httpx.ReadTimeout("timeout"))
    respx.get("https://huggingface.co/api/datasets/thuml/Time-Series-Library/tree/main", params={"recursive": "true"}).mock(
        side_effect=httpx.ConnectTimeout("timeout")
    )

    def _fail_dh(**_kw: Any) -> Path:
        raise AcquireError("not supported")

    ai = _ScriptedAI([TimeoutError("llm timeout")])
    item = _plan(slug="timeout-ds", source_url="https://portal.example.org/empty")
    with pytest.raises(AcquireError):
        execute_direct_download(
            item,
            tmp_path,
            PROXY,
            ai_client=ai,
            datahugger_fn=_fail_dh,
            fallback_repo_urls=["https://github.com/org/repo"],
            hf_benchmark_repos=["thuml/Time-Series-Library"],
            retry_wait_seconds=0.0,
        )
