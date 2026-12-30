"""T4.2 分支 A 直接下载执行器与确定性检查点校验器测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（10-30 条）+ 检查点完整性校验门禁（→ 目标 22+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import hashlib
import io
import tarfile
import zipfile
from pathlib import Path

import httpx
import pytest
import respx

from pc_app.pipeline.acquirers import (
    AcquireArtifact,
    AcquireError,
    AcquireTimeoutError,
    execute_direct_download,
    verify_checkpoint,
)
from shared.config import ProxyConfig
from shared.schemas import BatchTaskPlanItem

PROXY = ProxyConfig(scheme="http", host="127.0.0.1", port=7890, enabled=True)


def _plan(
    *,
    slug: str = "etth1",
    url: str = "https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETTh1.csv",
    tool: str = "httpx",
    exts: list[str] | None = None,
) -> BatchTaskPlanItem:
    return BatchTaskPlanItem(
        dataset_id=1,
        slug=slug,
        branch_type="direct_download",
        source_url=url,
        download_tool=tool,  # type: ignore[arg-type]
        expected_extensions=exts or [".csv", ".zip", ".tar.gz", ".npz"],
        target_mirror_dir=f"/ts_dataset_mirror/datasets/{slug}/",
        plan_rationale="direct download test",
    )


def _make_valid_zip_bytes() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("ETTh1.csv", "date,OT\n2020-01-01,10.5\n")
    return buf.getvalue()


def _make_valid_targz_bytes() -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        payload = b"date,OT\n2020-01-01,10.5\n"
        info = tarfile.TarInfo("ETTh1.csv")
        info.size = len(payload)
        tf.addfile(info, io.BytesIO(payload))
    return buf.getvalue()


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：httpx / gdown / huggingface_hub 代理注入与 CSV/ZIP/TAR.GZ 校验
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t42_ep_001_httpx_direct_download_injects_proxy_and_verifies_sha256(tmp_path: Path) -> None:
    """TC-T42-EP-001 [EP/正常输入] httpx 注入动态 VPN 代理下载有效 CSV，校验通过并算出精确 SHA256。"""
    csv_bytes = b"date,HUFL,OT\n2020-01-01 00:00:00,5.8,30.5\n"
    item = _plan()
    respx.get(item.source_url).mock(return_value=httpx.Response(200, content=csv_bytes))

    artifact = execute_direct_download(item, tmp_path, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert artifact.local_path.is_file()
    assert list(artifact.local_path.parent.glob("*.part")) == []

    ver = verify_checkpoint(artifact, item.expected_extensions)
    assert ver.passed is True
    assert ver.file_size == len(csv_bytes)
    assert ver.sha256 == hashlib.sha256(csv_bytes).hexdigest()
    assert ver.failure_reason == ""


def test_tc_t42_ep_002_gdown_and_hf_adapters_receive_proxy_port(tmp_path: Path) -> None:
    """TC-T42-EP-002 [EP/正常输入] gdown 与 huggingface_hub 下载器均准确接收当前动态 VPN 代理端口。"""
    seen_gdown: dict[str, object] = {}

    def fake_gdown(*, url: str, output: str, proxy: str | None) -> str:
        seen_gdown["url"] = url
        seen_gdown["proxy"] = proxy
        Path(output).write_bytes(_make_valid_zip_bytes())
        return output

    g_item = _plan(slug="weather", url="https://drive.google.com/uc?id=abc123", tool="gdown")
    g_art = execute_direct_download(g_item, tmp_path, proxy_cfg=PROXY, gdown_fn=fake_gdown)
    assert seen_gdown["proxy"] == "http://127.0.0.1:7890"
    assert verify_checkpoint(g_art, g_item.expected_extensions).passed is True

    seen_hf: dict[str, object] = {}

    def fake_hf(*, repo_id: str, local_dir: Path, proxy_url: str | None) -> Path:
        seen_hf["repo_id"] = repo_id
        seen_hf["proxy"] = proxy_url
        out = local_dir / "traffic.csv"
        out.write_bytes(b"t,v\n1,2\n")
        return out

    hf_item = _plan(slug="traffic", url="https://huggingface.co/datasets/thuml/traffic", tool="huggingface_hub")
    hf_art = execute_direct_download(hf_item, tmp_path, proxy_cfg=PROXY, hf_download_fn=fake_hf)
    assert seen_hf == {"repo_id": "thuml/traffic", "proxy": "http://127.0.0.1:7890"}
    assert verify_checkpoint(hf_art, hf_item.expected_extensions).passed is True


@pytest.mark.parametrize(
    ("filename", "payload"),
    [
        ("data.csv", b"a,b\n1,2\n"),
        ("data.zip", _make_valid_zip_bytes()),
        ("data.tar.gz", _make_valid_targz_bytes()),
    ],
)
def test_tc_t42_ep_003_verify_checkpoint_valid_archive_formats(
    tmp_path: Path,
    filename: str,
    payload: bytes,
) -> None:
    """TC-T42-EP-003 [EP/正常输入] 有效 CSV、ZIP、TAR.GZ 三类主流数据集格式校验全部放行。"""
    f = tmp_path / filename
    f.write_bytes(payload)
    art = AcquireArtifact(dataset_id=1, slug="d", local_path=f, tool_used="httpx", branch_type="direct_download")
    ver = verify_checkpoint(art, [".csv", ".zip", ".tar.gz"])
    assert ver.passed is True
    assert ver.file_size == len(payload)


# ---------------------------------------------------------------------------
# 2. [边界值分析 BVA & 信息缺失] 0B 空文件 vs 1B 最小非空文件、不存在文件
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("content", "expected_pass"), [(b"", False), (b"x", True)])
def test_tc_t42_bva_001_empty_vs_1_byte_file_boundary(tmp_path: Path, content: bytes, expected_pass: bool) -> None:
    """TC-T42-BVA-001 [BVA/信息缺失] 0 字节空文件严格拦截，1 字节最小合法文件放行。"""
    f = tmp_path / "b.csv"
    f.write_bytes(content)
    art = AcquireArtifact(dataset_id=1, slug="b", local_path=f, tool_used="httpx", branch_type="direct_download")
    ver = verify_checkpoint(art, [".csv"])
    assert ver.passed is expected_pass
    if not expected_pass:
        assert "空文件" in ver.failure_reason


def test_tc_t42_ep_004_missing_artifact_file_fails_verification(tmp_path: Path) -> None:
    """TC-T42-EP-004 [EP/信息缺失] 产物文件不存在时返回 passed=False 不编造空文件。"""
    art = AcquireArtifact(dataset_id=1, slug="m", local_path=tmp_path / "missing.csv", tool_used="httpx", branch_type="direct_download")
    ver = verify_checkpoint(art, [".csv"])
    assert ver.passed is False
    assert "不存在" in ver.failure_reason


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：伪装 CSV/ZIP 的 HTML 登录拦截页、后缀不在白名单冲突
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("filename", "html_payload"),
    [
        ("ETTh1.csv", b"<!DOCTYPE html><html><body>Google Drive Quota Exceeded</body></html>"),
        ("PEMS08.zip", b"<html><head><title>Sign in</title></head><body>Login required</body></html>"),
    ],
)
def test_tc_t42_dt_001_html_login_page_disguised_as_dataset_rejected(
    tmp_path: Path,
    filename: str,
    html_payload: bytes,
) -> None:
    """TC-T42-DT-001 [DT/信息矛盾] 后缀声明 .csv/.zip 但实测为 HTML 登录错页时 100% 拦截。"""
    f = tmp_path / filename
    f.write_bytes(html_payload)
    art = AcquireArtifact(dataset_id=1, slug="h", local_path=f, tool_used="httpx", branch_type="direct_download")
    ver = verify_checkpoint(art, [".csv", ".zip"])
    assert ver.passed is False
    assert "HTML" in ver.failure_reason


def test_tc_t42_dt_002_unexpected_extension_conflicts_with_whitelist(tmp_path: Path) -> None:
    """TC-T42-DT-002 [DT/信息矛盾] 落盘后缀 .exe 不在预期数据集白名单内被拦截。"""
    f = tmp_path / "malware.exe"
    f.write_bytes(b"MZ_BINARY")
    art = AcquireArtifact(dataset_id=1, slug="x", local_path=f, tool_used="httpx", branch_type="direct_download")
    ver = verify_checkpoint(art, [".csv", ".zip", ".npz"])
    assert ver.passed is False
    assert "后缀" in ver.failure_reason


# ---------------------------------------------------------------------------
# 4. [异常输出] EG 错误推测：损坏 ZIP、损坏 TAR.GZ、HTTP 404、gdown 返回 None
# ---------------------------------------------------------------------------


def test_tc_t42_eg_001_corrupted_zip_and_corrupted_targz_intercepted(tmp_path: Path) -> None:
    """TC-T42-EG-001 [EG/异常输出] 损坏截断的 ZIP（testzip 失败）与损坏 TAR.GZ 均 100% 拦截。"""
    bad_zip = tmp_path / "broken.zip"
    bad_zip.write_bytes(b"PK\x03\x04CORRUPTED_TRUNCATED_ZIP_STREAM")
    v1 = verify_checkpoint(
        AcquireArtifact(dataset_id=1, slug="z", local_path=bad_zip, tool_used="httpx", branch_type="direct_download"),
        [".zip"],
    )
    assert v1.passed is False and "ZIP" in v1.failure_reason

    bad_tgz = tmp_path / "broken.tar.gz"
    bad_tgz.write_bytes(b"\x1f\x8b\x08CORRUPT_GZIP_STREAM")
    v2 = verify_checkpoint(
        AcquireArtifact(dataset_id=1, slug="t", local_path=bad_tgz, tool_used="httpx", branch_type="direct_download"),
        [".tar.gz"],
    )
    assert v2.passed is False and "tar.gz" in v2.failure_reason


@respx.mock
def test_tc_t42_eg_002_http_404_and_gdown_empty_return_raise_acquire_error(tmp_path: Path) -> None:
    """TC-T42-EG-002 [EG/异常输出] 直链 HTTP 404 与 gdown 返回 None 均抛 AcquireError 且零 .part 残留。"""
    item = _plan()
    respx.get(item.source_url).mock(return_value=httpx.Response(404, text="Not Found"))
    with pytest.raises(AcquireError, match="404"):
        execute_direct_download(item, tmp_path, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert list((tmp_path / "etth1").glob("*.part")) == []

    g_item = _plan(slug="gbad", url="https://drive.google.com/uc?id=bad", tool="gdown")
    with pytest.raises(AcquireError, match="gdown"):
        execute_direct_download(g_item, tmp_path, proxy_cfg=PROXY, gdown_fn=lambda **kw: None)


# ---------------------------------------------------------------------------
# 5. [服务超时] ST 状态转换：下载超时重试恢复 & 持续超时清理 .part 抛 AcquireTimeoutError
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t42_st_001_download_transient_timeout_recovers_and_persistent_cleans_part(tmp_path: Path) -> None:
    """TC-T42-ST-001 [ST/服务超时] 模拟范围：respx 模拟直链下载超时，验证重试恢复与超限清理 .part，不涉外网。"""
    item = _plan()
    ok_bytes = b"date,OT\n2020-01-01,1.0\n"
    route_rec = respx.get(item.source_url).mock(
        side_effect=[httpx.ReadTimeout("t1"), httpx.Response(503, text="busy"), httpx.Response(200, content=ok_bytes)]
    )
    art = execute_direct_download(item, tmp_path, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert route_rec.call_count == 3
    assert art.local_path.read_bytes() == ok_bytes

    item_fail = _plan(slug="etth2", url="https://raw.githubusercontent.com/org/repo/main/ETTh2.csv")
    route_fail = respx.get(item_fail.source_url).mock(side_effect=httpx.ReadTimeout("always timeout"))
    with pytest.raises(AcquireTimeoutError, match="超时"):
        execute_direct_download(item_fail, tmp_path, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert route_fail.call_count == 3
    assert list((tmp_path / "etth2").glob("*.part")) == []
