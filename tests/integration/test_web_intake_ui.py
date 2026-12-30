"""T6.4 页面三：人工入库与 PDF 挖掘双栏全页（/intake）测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（3 通道人工入库 + PDF 挖掘 + 实时判重预览 + 409 告警 + AI 超时卡片，目标 10+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, TypeVar

import httpx
import pymupdf
import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel
from sqlmodel import Session, select

from pc_app.db import Dataset, DatasetAlias, create_db_engine, init_db
from pc_app.main import create_pc_app

T = TypeVar("T", bound=BaseModel)


class _FakeAI:
    def __init__(self, responses: list[Any]) -> None:
        self._responses = list(responses)

    def create(
        self,
        *,
        response_model: type[T],
        messages: list[dict[str, str]],
        max_retries: int = 3,
        temperature: float = 0.0,
    ) -> T:
        nxt = self._responses.pop(0)
        if isinstance(nxt, BaseException):
            raise nxt
        if isinstance(nxt, str):
            return response_model.model_validate_json(nxt)
        return response_model.model_validate(nxt)


def _make_valid_pdf_bytes(text: str) -> bytes:
    doc = pymupdf.open()
    page = doc.new_page()
    padded = (
        text
        + "\n\nExperimental protocol and baseline evaluation details for multivariate time series forecasting "
        "across multiple prediction horizons and rolling validation windows under standard normalization."
    )
    page.insert_textbox(pymupdf.Rect(50, 50, 540, 360), padded, fontsize=11)
    pix = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 120, 120), False)
    pix.clear_with(200)
    page.insert_image(pymupdf.Rect(72, 400, 192, 520), pixmap=pix)
    raw = doc.tobytes(deflate=False)
    doc.close()
    assert len(raw) >= 10240
    return raw


@pytest.fixture
def env(tmp_path: Path):
    ws = tmp_path / "ws"
    engine = create_db_engine(f"sqlite:///{tmp_path / 't64.db'}")
    init_db(engine)
    app = create_pc_app(engine=engine, workspace_dir=ws, retry_wait_seconds=0.0)
    client = TestClient(app)
    yield {"ws": ws, "engine": engine, "app": app, "client": client}
    engine.dispose()


# ---------------------------------------------------------------------------
# 1. [正常输入] EP：双栏入库页、3 大通道、PDF 挖掘、URL 双分支与手工入库
# ---------------------------------------------------------------------------


def test_tc_t64_ep_001_intake_page_and_preview_partial_render_three_channels(env: dict[str, Any]) -> None:
    """TC-T64-EP-001 [EP/正常输入] GET /intake 渲染 3 大入库通道与右栏预览；GET /partials/intake/preview 返回 200。"""
    resp = env["client"].get("/intake")
    assert resp.status_code == 200
    html = resp.text
    assert "intake-grid" in html
    assert "PDF" in html
    assert "direct_download" in html
    assert "code_build" in html
    assert "手工" in html or "人工" in html
    assert "主干" in html and "别名" in html

    preview = env["client"].get("/partials/intake/preview")
    assert preview.status_code == 200


def test_tc_t64_ep_002_pdf_upload_channel_extracts_saves_and_renders_json_preview(env: dict[str, Any]) -> None:
    """TC-T64-EP-002 [EP/正常输入] 网页提交合法论文 PDF 挖掘后正确提取数据集、持久化入库并渲染 JSON 预览。"""
    url = "https://raw.githubusercontent.com/org/repo/main/Weather.csv"
    pdf_bytes = _make_valid_pdf_bytes(
        f"4.1 Datasets\nWe evaluate on Weather benchmark available at {url} for forecasting."
    )
    env["app"].state.ai_client = _FakeAI([
        {
            "paper_id": "p_any",
            "paper_title": "Weather Paper",
            "venue": "ICLR",
            "year": 2025,
            "has_dataset": True,
            "datasets": [
                {
                    "name": "Weather",
                    "aliases": ["Weather-21"],
                    "acquisition_type": "direct_download",
                    "access_url": url,
                    "access_method": "GitHub Raw 直链下载",
                    "source_repo": "",
                    "evidence": f"We evaluate on Weather benchmark available at {url}.",
                }
            ],
        }
    ])

    resp = env["client"].post(
        "/partials/intake/pdf",
        files={"file": ("weather_paper.pdf", pdf_bytes, "application/pdf")},
        data={"title": "Weather Paper", "venue": "ICLR", "year": "2025"},
    )
    assert resp.status_code == 200
    assert "Weather" in resp.text
    assert "language-json" in resp.text

    with Session(env["engine"]) as session:
        rows = list(session.exec(select(Dataset)).all())
        assert len(rows) == 1 and rows[0].name == "Weather"


def test_tc_t64_ep_003_url_and_manual_intake_channels_persist_and_show_preview(env: dict[str, Any]) -> None:
    """TC-T64-EP-003 [EP/正常输入] 通道 2 按链接/Git 入库与通道 3 人工手工登记均正常落库并回显右栏预览。"""
    r_url = env["client"].post(
        "/partials/intake/from-url",
        data={
            "name": "PEMS08",
            "source_url": "https://github.com/wanhuaiyu/ASTGCN.git",
            "acquisition_type": "code_build",
            "aliases": "PeMS-08, PEMS_08",
        },
    )
    assert r_url.status_code == 200
    assert "PEMS08" in r_url.text
    assert "language-json" in r_url.text

    r_man = env["client"].post(
        "/partials/intake/manual",
        data={
            "name": "LabPrivateTS",
            "acquisition_type": "manual_or_unknown",
            "access_url": "",
            "access_method": "实验室内部硬盘归档",
            "domain": "工业与设备",
        },
    )
    assert r_man.status_code == 200
    assert "LabPrivateTS" in r_man.text
    with Session(env["engine"]) as session:
        assert {d.name for d in session.exec(select(Dataset)).all()} == {"PEMS08", "LabPrivateTS"}


# ---------------------------------------------------------------------------
# 2. [信息缺失] EP：缺必填字段表单与不含数据集的纯理论 PDF 明确提示且零入库
# ---------------------------------------------------------------------------


def test_tc_t64_ep_004_missing_form_fields_and_theory_pdf_do_not_insert(env: dict[str, Any]) -> None:
    """TC-T64-EP-004 [EP/信息缺失] 表单缺失必填名称/链接或上传纯理论无数据集 PDF 时清晰提示且零入库。"""
    r_miss = env["client"].post(
        "/partials/intake/from-url",
        data={"name": "", "source_url": "", "acquisition_type": "direct_download"},
    )
    assert r_miss.status_code == 200
    assert "缺失" in r_miss.text or "必填" in r_miss.text

    theory_pdf = _make_valid_pdf_bytes("1. Introduction\nWe prove convergence bounds for linear operators in Hilbert spaces.")
    r_pdf = env["client"].post(
        "/partials/intake/pdf",
        files={"file": ("theory.pdf", theory_pdf, "application/pdf")},
        data={"title": "Pure Theory"},
    )
    assert r_pdf.status_code == 200
    assert "未提取到数据集" in r_pdf.text

    with Session(env["engine"]) as session:
        assert list(session.exec(select(Dataset)).all()) == []


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：提交重名/重别名渲染 409 Conflict 红色冲突告警卡并附主干详情跳转
# ---------------------------------------------------------------------------


def test_tc_t64_dt_001_duplicate_submission_renders_409_conflict_card_with_link(env: dict[str, Any]) -> None:
    """TC-T64-DT-001 [DT/信息矛盾] 通道 2 提交命中已有别名 ETT-h1 时渲染 409 冲突红卡并给出 /datasets/etth1 跳转。"""
    with Session(env["engine"]) as session:
        ds = Dataset(
            slug="etth1",
            name="ETTh1",
            normalized_name="etth1",
            acquisition_type="direct_download",
            access_url="https://a.org/etth1.csv",
            access_method="direct",
            status="downloaded",
        )
        session.add(ds)
        session.flush()
        assert ds.dataset_id is not None
        session.add(DatasetAlias(dataset_id=ds.dataset_id, alias_name="ETT-h1", normalized_alias="etth1"))
        session.commit()

    resp = env["client"].post(
        "/partials/intake/from-url",
        data={
            "name": "ETT-h1",
            "source_url": "https://other.org/dup.csv",
            "acquisition_type": "direct_download",
        },
    )
    assert resp.status_code == 200
    assert "409" in resp.text
    assert "/datasets/etth1" in resp.text
    assert "ETTh1" in resp.text


# ---------------------------------------------------------------------------
# 4. [异常输出] EG 错误推测：伪装 PDF 与 AI 连续非法 JSON 渲染规范错误卡无白屏
# ---------------------------------------------------------------------------


def test_tc_t64_eg_001_disguised_html_pdf_renders_clean_error_card(env: dict[str, Any]) -> None:
    """TC-T64-EG-001 [EG/异常输出] 上传伪装 .pdf 的 HTML 文件拦截并展示规范错误告警卡，绝不白屏或泄漏堆栈。"""
    resp = env["client"].post(
        "/partials/intake/pdf",
        files={"file": ("fake.pdf", b"<html><body>403 Access Denied</body></html>", "application/pdf")},
    )
    assert resp.status_code == 200
    assert "400" in resp.text or "无效" in resp.text or "PDF" in resp.text
    assert "Traceback" not in resp.text


def test_tc_t64_eg_002_ai_invalid_json_renders_clean_422_error_card(env: dict[str, Any]) -> None:
    """TC-T64-EG-002 [EG/异常输出] AI 连续 3 次返回非法 JSON 时呈现 422 校验失败告警卡与重试引导。"""
    pdf_bytes = _make_valid_pdf_bytes("4.1 Datasets\nWe evaluate on Weather dataset at https://files.example.org/w.csv.")
    env["app"].state.ai_client = _FakeAI(["{bad json", "{bad json", "{bad json"])

    resp = env["client"].post(
        "/partials/intake/pdf",
        files={"file": ("bad_ai.pdf", pdf_bytes, "application/pdf")},
    )
    assert resp.status_code == 200
    assert "422" in resp.text
    assert "Traceback" not in resp.text


# ---------------------------------------------------------------------------
# 5. [服务超时] ST 状态转换：模拟范围：TestClient 注入超时 FakeAI，不请求真实大模型
# ---------------------------------------------------------------------------


def test_tc_t64_st_001_ai_timeout_during_pdf_mining_renders_retryable_timeout_card(env: dict[str, Any]) -> None:
    """TC-T64-ST-001 [ST/服务超时] 模拟范围：FakeAI 连续 3 次抛 ReadTimeout→右栏渲染可重试超时告警卡而不崩溃。"""
    pdf_bytes = _make_valid_pdf_bytes("4.1 Datasets\nWe evaluate on Solar dataset at https://files.example.org/s.csv.")
    env["app"].state.ai_client = _FakeAI([
        httpx.ReadTimeout("t1"),
        httpx.ReadTimeout("t2"),
        httpx.ReadTimeout("t3"),
    ])

    resp = env["client"].post(
        "/partials/intake/pdf",
        files={"file": ("timeout.pdf", pdf_bytes, "application/pdf")},
    )
    assert resp.status_code == 200
    assert "超时" in resp.text
    assert "重试" in resp.text
