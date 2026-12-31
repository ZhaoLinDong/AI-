"""大文件 HTTP Range 断点续传（防 SSL EOF/代理断连白下）与实时下载进度条测试（ISO/IEC/IEEE 29119-3 / 29119-4）。

覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）。
"""

from __future__ import annotations

import io
import ssl
import zipfile
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from fastapi.testclient import TestClient

from pc_app.db import create_db_engine, init_db
from pc_app.main import create_pc_app
from pc_app.pipeline.acquirers import (
    CapacityOverflowError,
    DownloadProgress,
    execute_direct_download,
    verify_checkpoint,
)
from shared.config import ProxyConfig
from shared.schemas import BatchTaskPlanItem

PROXY = ProxyConfig(scheme="http", host="127.0.0.1", port=7897, enabled=True)


def _make_large_zip_bytes() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("satsm.csv", ("2025-01-01,1.2345\n" * 2000).encode("utf-8"))
    return buf.getvalue()


def _plan(slug: str = "satsm", url: str = "https://files.example.org/data_IJGI18.zip") -> BatchTaskPlanItem:
    return BatchTaskPlanItem(
        dataset_id=26,
        slug=slug,
        branch_type="direct_download",
        source_url=url,
        download_tool="httpx",
        expected_extensions=[".zip", ".csv"],
        target_mirror_dir=f"/ts_dataset_mirror/datasets/{slug}/",
        plan_rationale="resume test",
    )


class _BrokenMidStream(httpx.SyncByteStream):
    def __init__(self, chunk: bytes, exc: Exception) -> None:
        self._chunk = chunk
        self._exc = exc

    def __iter__(self):
        yield self._chunk
        raise self._exc


@respx.mock
def test_tc_dl_ep_001_http_range_resume_recovers_after_ssl_eof_without_redownloading(tmp_path: Path) -> None:
    """TC-DL-EP-001 [EP/ST] 下载中途遇 SSL UNEXPECTED_EOF_WHILE_READING 时保留 .part，发 Range 206 续传并无损拼合。"""
    full_zip = _make_large_zip_bytes()
    split = len(full_zip) // 2
    seen_ranges: list[str | None] = []
    progress_events: list[DownloadProgress] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        rng = request.headers.get("range")
        seen_ranges.append(rng)
        if rng is None:
            return httpx.Response(
                200,
                headers={"content-type": "application/zip", "content-length": str(len(full_zip))},
                stream=_BrokenMidStream(
                    full_zip[:split],
                    ssl.SSLEOFError("[SSL: UNEXPECTED_EOF_WHILE_READING] EOF occurred in violation of protocol"),
                ),
            )
        assert rng == f"bytes={split}-"
        return httpx.Response(
            206,
            headers={
                "content-type": "application/zip",
                "content-length": str(len(full_zip) - split),
                "content-range": f"bytes {split}-{len(full_zip) - 1}/{len(full_zip)}",
            },
            content=full_zip[split:],
        )

    respx.get("https://files.example.org/data_IJGI18.zip").mock(side_effect=_handler)

    art = execute_direct_download(
        _plan(),
        tmp_path,
        PROXY,
        retry_wait_seconds=0.0,
        on_progress=progress_events.append,
    )
    assert seen_ranges == [None, f"bytes={split}-"]
    assert art.local_path.read_bytes() == full_zip
    assert verify_checkpoint(art, [".zip"]).passed is True
    assert any(ev.resumed_from_bytes == split for ev in progress_events)
    assert progress_events[-1].downloaded_bytes == len(full_zip)
    assert progress_events[-1].percent == pytest.approx(100.0, abs=0.1)


@respx.mock
def test_tc_dl_ep_002_progress_callback_reports_bytes_total_percent_and_speed(tmp_path: Path) -> None:
    """TC-DL-EP-002 [EP/正常输入] 正常流式下载实时回调已下字节、总字节、百分比、网速与文件名。"""
    payload = _make_large_zip_bytes()
    respx.get("https://files.example.org/data_IJGI18.zip").mock(
        return_value=httpx.Response(
            200,
            headers={"content-type": "application/zip", "content-length": str(len(payload))},
            content=payload,
        )
    )
    events: list[DownloadProgress] = []
    art = execute_direct_download(
        _plan(),
        tmp_path,
        PROXY,
        retry_wait_seconds=0.0,
        on_progress=events.append,
    )
    assert art.local_path.is_file()
    assert len(events) >= 1
    last = events[-1]
    assert last.slug == "satsm"
    assert last.filename == "data_IJGI18.zip"
    assert last.downloaded_bytes == len(payload)
    assert last.total_bytes == len(payload)
    assert last.speed_bps >= 0


@respx.mock
def test_tc_dl_dt_001_server_without_range_support_returns_200_restarts_cleanly_no_corruption(tmp_path: Path) -> None:
    """TC-DL-DT-001 [DT/防拼接损坏] 服务端不支持 Range 而在续传时返回 200 全量文件时，自动截断重写绝不拼出双倍损坏文件。"""
    full_zip = _make_large_zip_bytes()
    split = len(full_zip) // 3
    calls = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(
                200,
                headers={"content-type": "application/zip", "content-length": str(len(full_zip))},
                stream=_BrokenMidStream(full_zip[:split], httpx.ReadError("socket reset")),
            )
        # 服务端忽略 Range 返回完整 200
        return httpx.Response(
            200,
            headers={"content-type": "application/zip", "content-length": str(len(full_zip))},
            content=full_zip,
        )

    respx.get("https://files.example.org/data_IJGI18.zip").mock(side_effect=_handler)
    art = execute_direct_download(_plan(), tmp_path, PROXY, retry_wait_seconds=0.0)
    assert calls == 2
    assert art.local_path.read_bytes() == full_zip
    assert verify_checkpoint(art, [".zip"]).passed is True


@respx.mock
def test_tc_dl_bva_001_resumed_download_respects_max_bytes_capacity_limit(tmp_path: Path) -> None:
    """TC-DL-BVA-001 [BVA/容量边界] 断点续传累加总字节超过 max_bytes 时立刻中止并清理 .part。"""
    full_zip = _make_large_zip_bytes()
    split = len(full_zip) // 2

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.headers.get("range") is None:
            return httpx.Response(
                200,
                headers={"content-type": "application/zip"},
                stream=_BrokenMidStream(full_zip[:split], httpx.ReadError("reset")),
            )
        return httpx.Response(
            206,
            headers={"content-type": "application/zip", "content-range": f"bytes {split}-{len(full_zip) - 1}/{len(full_zip)}"},
            content=full_zip[split:],
        )

    respx.get("https://files.example.org/data_IJGI18.zip").mock(side_effect=_handler)
    with pytest.raises(CapacityOverflowError):
        execute_direct_download(_plan(), tmp_path, PROXY, max_bytes=split + 100, retry_wait_seconds=0.0)
    assert not (tmp_path / "satsm" / "data_IJGI18.zip.part").exists()


def test_tc_dl_ui_001_pipeline_state_and_page_expose_download_progress_bar(tmp_path: Path) -> None:
    """TC-DL-UI-001 [EP/UI] /api/pipeline/state 返回 download_progress；/pipeline 渲染实时下载进度条卡片与速率占位。"""
    engine = create_db_engine(f"sqlite:///{tmp_path / 'dl_ui.db'}")
    init_db(engine)
    app = create_pc_app(engine=engine, workspace_dir=tmp_path / "ws", retry_wait_seconds=0.0, enable_scheduler=False)
    app.state.pipeline_state["download_progress"] = {
        "active": True,
        "slug": "satsm",
        "filename": "data_IJGI18.zip",
        "downloaded_bytes": 5 * 1024**3,
        "total_bytes": 10 * 1024**3,
        "percent": 50.0,
        "speed_bps": 2 * 1024**2,
        "resumed_from_bytes": 1024**3,
        "eta_seconds": 2500,
    }
    client = TestClient(app)

    st = client.get("/api/pipeline/state").json()
    assert st["download_progress"]["active"] is True
    assert st["download_progress"]["slug"] == "satsm"
    assert st["download_progress"]["percent"] == 50.0

    html = client.get("/pipeline").text
    assert 'id="download-progress-card"' in html
    assert 'id="download-progress-bar"' in html
    assert 'id="download-progress-speed"' in html
    engine.dispose()


@respx.mock
def test_streaming_zenodo_resume_uses_record_file_without_redownloading(tmp_path: Path) -> None:
    item = _plan(url="https://zenodo.org/records/5712933").model_copy(update={"download_tool":"datahugger"})
    partial = tmp_path / item.slug / "data_IJGI18.zip.part"
    partial.parent.mkdir()
    data = _make_large_zip_bytes()
    partial.write_bytes(data[:300])
    route = respx.get("https://zenodo.org/records/5712933/files/data_IJGI18.zip?download=1").respond(
        206, content=data[300:], headers={"content-range": f"bytes 300-{len(data)-1}/{len(data)}"})
    result = execute_direct_download(item, tmp_path, PROXY, retry_wait_seconds=0)
    assert route.calls[0].request.headers["range"] == "bytes=300-"
    assert result.local_path.read_bytes() == data
