"""T2.3 PDF 流式下载、%PDF- 文件头验真与 pymupdf4llm + fitz 超链接提取测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（10-30 条）+ PDF 验真门禁加成（→ 目标 22+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import httpx
import pymupdf
import pytest
import respx

from pc_app.pipeline.paper_fetcher import PaperMetaDTO
from pc_app.pipeline.pdf_processor import (
    MIN_VALID_PDF_BYTES,
    InvalidPdfError,
    PdfDownloadError,
    download_and_verify_pdf,
    parse_pdf_to_markdown,
    verify_pdf_file,
)
from shared.config import ProxyConfig

PROXY = ProxyConfig(scheme="http", host="127.0.0.1", port=7890, enabled=True)


def _make_academic_pdf_bytes(
    *,
    with_link: bool = True,
    pad_to_min_size: bool = True,
    encrypt: bool = False,
) -> bytes:
    """用 PyMuPDF 构造真实双栏学术论文 PDF（可选嵌入隐藏超链接与加密），满足 >=10KB 真实门槛。"""
    doc = pymupdf.open()
    page = doc.new_page(width=595, height=842)
    # 标题
    page.insert_text((50, 50), "TimeXer: Time Series Forecasting Benchmark Study", fontsize=14)
    # 左栏与右栏文本
    left_rect = pymupdf.Rect(40, 80, 285, 760)
    right_rect = pymupdf.Rect(310, 80, 555, 760)
    left_text = (
        "1 Introduction\n"
        "Long-term time series forecasting is critical for energy, traffic, and weather systems. "
        "LEFT_COL_MARKER appears in the first column before right column text. "
        + ("Empirical time series observations across hourly granularity are studied. " * 14)
    )
    right_text = (
        "4.1 Datasets\n"
        "RIGHT_COL_MARKER evaluates on ETTh1, ETTh2, Weather, and PEMS08 benchmarks. "
        "All preprocessed CSV files are publicly available here for reproducibility. "
        + ("Detailed statistics of each benchmark are reported in Appendix A. " * 14)
    )
    page.insert_textbox(left_rect, left_text, fontsize=10)
    page.insert_textbox(right_rect, right_text, fontsize=10)

    if with_link:
        link_rect = pymupdf.Rect(310, 120, 480, 155)
        page.insert_link(
            {
                "kind": pymupdf.LINK_URI,
                "from": link_rect,
                "uri": "https://drive.google.com/drive/folders/1ZOYpTUa82_jCcxIdTmyr0LXQfvaM9vIy",
            }
        )

    if pad_to_min_size:
        p2 = doc.new_page(width=595, height=842)
        p2.insert_textbox(
            pymupdf.Rect(40, 40, 555, 300),
            "Appendix A Dataset Details\nETTh1 Electricity Transformer hourly measurements and Weather dataset logs.",
            fontsize=10,
        )
        # 嵌入一张真实小型曲线图占位（与真实学术论文含 Figure 1 一致，确保体积 > 10KB）
        pix = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 220, 120), False)
        pix.clear_with(240)
        p2.insert_image(pymupdf.Rect(60, 320, 500, 560), pixmap=pix)
        # 嵌入非压缩流确保加密/非加密态均 >= 15KB
        data = (
            doc.tobytes(encryption=pymupdf.PDF_ENCRYPT_AES_256, user_pw="secret", owner_pw="owner", expand=255)
            if encrypt
            else doc.tobytes(expand=255)
        )
    else:
        data = doc.tobytes()
    doc.close()
    return data


def _make_scanned_image_pdf_bytes() -> bytes:
    """构造纯图像无文本层的扫描版 PDF（>=10KB）。"""
    doc = pymupdf.open()
    page = doc.new_page(width=595, height=842)
    pix = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 200, 200), False)
    pix.clear_with(180)
    page.insert_image(pymupdf.Rect(50, 50, 500, 500), pixmap=pix)
    for _ in range(3):
        p = doc.new_page(width=595, height=842)
        p.insert_image(pymupdf.Rect(50, 50, 500, 500), pixmap=pix)
    data = doc.tobytes(deflate=False)
    doc.close()
    return data


def _sample_paper(pdf_url: str = "https://arxiv.org/pdf/2402.19072.pdf") -> PaperMetaDTO:
    return PaperMetaDTO(
        paper_id="oa_W2402",
        source_key="openalex_neurips",
        title="TimeXer",
        normalized_title="timexer",
        venue="NeurIPS",
        year=2024,
        pdf_url=pdf_url,
    )


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：流式下载验真 + 双栏顺序还原 + 隐藏超链接完整提取
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t23_ep_001_stream_download_verify_and_parse_double_column_with_links(tmp_path: Path) -> None:
    """TC-T23-EP-001 [EP/正常输入] 合法双栏带超链接 PDF 下载保存、SHA256 精确、阅读顺序与 URI 完整提取。"""
    pdf_bytes = _make_academic_pdf_bytes(with_link=True, pad_to_min_size=True)
    assert len(pdf_bytes) >= MIN_VALID_PDF_BYTES

    respx.get("https://arxiv.org/pdf/2402.19072.pdf").mock(
        return_value=httpx.Response(200, content=pdf_bytes, headers={"content-type": "application/pdf"})
    )

    verified = download_and_verify_pdf(_sample_paper(), tmp_path, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert verified.pdf_path.exists()
    assert verified.file_size == len(pdf_bytes)
    assert verified.sha256 == hashlib.sha256(pdf_bytes).hexdigest()
    assert list(tmp_path.glob("*.part")) == []

    parsed = parse_pdf_to_markdown(verified.pdf_path)
    assert parsed.is_readable is True
    assert parsed.page_count == 2
    assert "LEFT_COL_MARKER" in parsed.markdown
    assert "RIGHT_COL_MARKER" in parsed.markdown
    assert parsed.markdown.index("LEFT_COL_MARKER") < parsed.markdown.index("RIGHT_COL_MARKER")
    uris = [link.uri for link in parsed.embedded_links]
    assert "https://drive.google.com/drive/folders/1ZOYpTUa82_jCcxIdTmyr0LXQfvaM9vIy" in uris


# ---------------------------------------------------------------------------
# 2. [边界值分析 BVA] 10KB 临界体积（10239B vs 10240B）与 200 字符可读门槛
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("size_delta", "should_pass"), [(-1, False), (0, True)])
def test_tc_t23_bva_001_min_valid_pdf_bytes_boundary(tmp_path: Path, size_delta: int, should_pass: bool) -> None:
    """TC-T23-BVA-001 [BVA/异常输出] 校验 PDF 最小体积边界 min_bytes-1 与 min_bytes。"""
    raw = _make_academic_pdf_bytes(with_link=False, pad_to_min_size=False)
    pdf_path = tmp_path / "boundary.pdf"
    pdf_path.write_bytes(raw)
    threshold = len(raw) - size_delta  # size_delta=-1 -> threshold = len+1 (fail); 0 -> threshold = len (pass)

    if should_pass:
        res = verify_pdf_file(pdf_path, min_bytes=threshold)
        assert res.file_size == len(raw)
    else:
        with pytest.raises(InvalidPdfError, match="体积过小"):
            verify_pdf_file(pdf_path, min_bytes=threshold)


def test_tc_t23_bva_002_no_link_pdf_returns_empty_link_list(tmp_path: Path) -> None:
    """TC-T23-BVA-002 [BVA/信息缺失] 无嵌入超链接 PDF 如实返回空列表，绝不编造链接。"""
    pdf_path = tmp_path / "nolinks.pdf"
    pdf_path.write_bytes(_make_academic_pdf_bytes(with_link=False, pad_to_min_size=True))

    parsed = parse_pdf_to_markdown(pdf_path)
    assert parsed.is_readable is True
    assert parsed.embedded_links == []


# ---------------------------------------------------------------------------
# 3. [信息缺失] EP：扫描版纯图 PDF 标不可读；缺失 pdf_url 报错不瞎猜
# ---------------------------------------------------------------------------


def test_tc_t23_ep_002_scanned_image_only_pdf_marked_unreadable(tmp_path: Path) -> None:
    """TC-T23-EP-002 [EP/信息缺失] 无可选中文本的纯图扫描 PDF 准确标记 is_readable=False，绝不虚构正文。"""
    pdf_path = tmp_path / "scanned.pdf"
    pdf_bytes = _make_scanned_image_pdf_bytes()
    assert len(pdf_bytes) >= MIN_VALID_PDF_BYTES
    pdf_path.write_bytes(pdf_bytes)

    verified = verify_pdf_file(pdf_path)
    assert verified.file_size == len(pdf_bytes)

    parsed = parse_pdf_to_markdown(pdf_path)
    assert parsed.is_readable is False
    assert parsed.char_count < 200
    assert parsed.embedded_links == []


def test_tc_t23_ep_003_missing_pdf_url_or_missing_local_file_raises_invalid_pdf(tmp_path: Path) -> None:
    """TC-T23-EP-003 [EP/信息缺失] paper.pdf_url 为空或本地文件不存在时直接报 InvalidPdfError。"""
    with pytest.raises(InvalidPdfError, match="pdf_url"):
        download_and_verify_pdf(_sample_paper(pdf_url=""), tmp_path, proxy_cfg=PROXY)

    with pytest.raises(InvalidPdfError, match="不存在"):
        verify_pdf_file(tmp_path / "ghost.pdf")


# ---------------------------------------------------------------------------
# 4. [信息矛盾] DT 判定表：伪装 application/pdf 的 HTML 登录页、Content-Length 冲突
# ---------------------------------------------------------------------------


@respx.mock
@pytest.mark.parametrize(
    ("fake_body", "headers"),
    [
        (b"<html><body>Please login to IEEE Xplore</body></html>" * 400, {"content-type": "application/pdf"}),
        (b"<!DOCTYPE html><div>403 Forbidden</div>" * 400, {"content-type": "application/pdf"}),
    ],
)
def test_tc_t23_dt_001_html_disguised_as_pdf_100pct_blocked(
    tmp_path: Path,
    fake_body: bytes,
    headers: dict[str, str],
) -> None:
    """TC-T23-DT-001 [DT/信息矛盾] 响应头声明 application/pdf 但字节头实为 HTML 页时 100% 拦截且清 .part。"""
    respx.get("https://arxiv.org/pdf/2402.19072.pdf").mock(
        return_value=httpx.Response(200, content=fake_body, headers=headers)
    )
    with pytest.raises(InvalidPdfError, match="%PDF-"):
        download_and_verify_pdf(_sample_paper(), tmp_path, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert list(tmp_path.glob("*.part")) == []
    assert list(tmp_path.glob("*.pdf")) == []


@respx.mock
def test_tc_t23_dt_002_truncated_under_10kb_pdf_blocked(tmp_path: Path) -> None:
    """TC-T23-DT-002 [DT/信息矛盾] 虽带 %PDF- 头但体积不足 10KB 的截断文件被拦截并清理 .part。"""
    tiny_pdf = _make_academic_pdf_bytes(with_link=False, pad_to_min_size=False)
    assert len(tiny_pdf) < MIN_VALID_PDF_BYTES

    respx.get("https://arxiv.org/pdf/2402.19072.pdf").mock(
        return_value=httpx.Response(200, content=tiny_pdf)
    )
    with pytest.raises(InvalidPdfError, match="体积过小"):
        download_and_verify_pdf(_sample_paper(), tmp_path, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert list(tmp_path.glob("*.part")) == []


# ---------------------------------------------------------------------------
# 5. [异常输出] EG 错误推测：损坏截断 PDF 字节流、需密码加密 PDF、HTTP 404
# ---------------------------------------------------------------------------


def test_tc_t23_eg_001_corrupted_pdf_bytes_with_valid_header_rejected(tmp_path: Path) -> None:
    """TC-T23-EG-001 [EG/异常输出] 带 %PDF- 头且 >10KB 但内部结构完全损坏的脏字节被 fitz 拦截。"""
    corrupt_path = tmp_path / "corrupt.pdf"
    corrupt_path.write_bytes(b"%PDF-1.7\n" + b"\x00\xffCORRUPTED_GARBAGE" * 1000)

    with pytest.raises(InvalidPdfError, match="损坏|无法解析"):
        verify_pdf_file(corrupt_path)


def test_tc_t23_eg_002_password_encrypted_pdf_rejected(tmp_path: Path) -> None:
    """TC-T23-EG-002 [EG/异常输出] 加密不可解密 PDF 被拦截抛出 InvalidPdfError。"""
    enc_bytes = _make_academic_pdf_bytes(with_link=False, pad_to_min_size=True, encrypt=True)
    enc_path = tmp_path / "encrypted.pdf"
    enc_path.write_bytes(enc_bytes)

    with pytest.raises(InvalidPdfError, match="加密"):
        verify_pdf_file(enc_path)
    with pytest.raises(InvalidPdfError, match="加密"):
        parse_pdf_to_markdown(enc_path)


@respx.mock
def test_tc_t23_eg_003_http_404_download_fails_cleanly_without_part_residue(tmp_path: Path) -> None:
    """TC-T23-EG-003 [EG/异常输出] 下载源返回 HTTP 404 抛 PdfDownloadError 且无 .part 残留。"""
    respx.get("https://arxiv.org/pdf/2402.19072.pdf").mock(return_value=httpx.Response(404, text="Not Found"))
    with pytest.raises(PdfDownloadError, match="404"):
        download_and_verify_pdf(_sample_paper(), tmp_path, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert list(tmp_path.glob("*.part")) == []


# ---------------------------------------------------------------------------
# 6. [服务超时] ST 状态转换：流式下载重试恢复 & 连续 3 次超时清理 .part 回退
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t23_st_001_stream_timeout_recovers_within_3_retries(tmp_path: Path) -> None:
    """TC-T23-ST-001 [ST/服务超时] 模拟范围：respx 模拟 PDF 下载前 2 次超时第 3 次成功，不访问真实公网。"""
    pdf_bytes = _make_academic_pdf_bytes(with_link=False, pad_to_min_size=True)
    route = respx.get("https://arxiv.org/pdf/2402.19072.pdf").mock(
        side_effect=[
            httpx.ReadTimeout("timeout 1"),
            httpx.Response(503, text="busy"),
            httpx.Response(200, content=pdf_bytes),
        ]
    )
    verified = download_and_verify_pdf(_sample_paper(), tmp_path, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert route.call_count == 3
    assert verified.pdf_path.exists()
    assert list(tmp_path.glob("*.part")) == []


@respx.mock
def test_tc_t23_st_002_persistent_stream_timeout_cleans_part_and_raises(tmp_path: Path) -> None:
    """TC-T23-ST-002 [ST/服务超时] 模拟范围：respx 模拟连续 3 次 ReadTimeout，验证重试 3 次后清理 .part。"""
    route = respx.get("https://arxiv.org/pdf/2402.19072.pdf").mock(side_effect=httpx.ReadTimeout("always timeout"))
    with pytest.raises(PdfDownloadError, match="超时"):
        download_and_verify_pdf(_sample_paper(), tmp_path, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert route.call_count == 3
    assert list(tmp_path.glob("*.part")) == []
    assert list(tmp_path.glob("*.pdf")) == []


@respx.mock
def test_tc_t23_ep_004_domestic_cn_pdf_uses_direct_channel_without_proxy(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TC-T23-EP-004 [EP/正常输入] 中文期刊论文 PDF 下载强制走国内直连通道，不注入 VPN 代理。"""
    from shared.config import HttpClientFactory

    pdf_bytes = _make_academic_pdf_bytes(with_link=False, pad_to_min_size=True)
    observed: list[tuple[str, object]] = []
    real_build = HttpClientFactory.build_client

    def spy(channel: str, proxy_cfg=None, timeout: float = 30.0):  # type: ignore[no-untyped-def]
        observed.append((channel, proxy_cfg))
        return real_build(channel, proxy_cfg=proxy_cfg, timeout=timeout)  # type: ignore[arg-type]

    monkeypatch.setattr(HttpClientFactory, "build_client", staticmethod(spy))
    url = "http://cjc.ict.ac.cn/qwjs/pdf/2025.pdf"
    respx.get(url).mock(return_value=httpx.Response(200, content=pdf_bytes))

    cn_paper = PaperMetaDTO(
        paper_id="cjc_1",
        source_key="cn_cjc",
        title="中文时序论文",
        normalized_title="中文时序论文",
        venue="计算机学报",
        year=2025,
        pdf_url=url,
    )
    res = download_and_verify_pdf(cn_paper, tmp_path, proxy_cfg=PROXY, retry_wait_seconds=0.0)
    assert observed == [("domestic", None)]
    assert res.pdf_path.exists()


@pytest.mark.parametrize(("threshold", "expected_readable"), [(199, True), (999999, False)])
def test_tc_t23_bva_003_min_readable_chars_threshold_boundary(
    tmp_path: Path,
    threshold: int,
    expected_readable: bool,
) -> None:
    """TC-T23-BVA-003 [BVA/正常输入] 可读字符数门槛边界验证 is_readable 判定准确。"""
    pdf_path = tmp_path / "read_bva.pdf"
    pdf_path.write_bytes(_make_academic_pdf_bytes(with_link=False, pad_to_min_size=True))
    parsed = parse_pdf_to_markdown(pdf_path, min_readable_chars=threshold)
    assert parsed.is_readable is expected_readable
