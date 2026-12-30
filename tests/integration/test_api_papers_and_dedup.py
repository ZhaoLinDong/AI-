"""T3.3 论文采集 / 导入 / 手动传 PDF 挖掘与一键去重 HTTP 路由测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（基线 10-30 条 → 目标 22+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, TypeVar

import httpx
import pymupdf
import pytest
import respx
from fastapi.testclient import TestClient
from pydantic import BaseModel
from sqlmodel import Session, select

from pc_app.db import Dataset, DatasetAlias, create_db_engine, init_db
from pc_app.main import create_pc_app

T = TypeVar("T", bound=BaseModel)


class _FakeAI:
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
        if isinstance(nxt, str):
            return response_model.model_validate_json(nxt)
        return response_model.model_validate(nxt)


def _valid_pdf_bytes(*, with_dataset_text: bool = True) -> bytes:
    doc = pymupdf.open()
    page = doc.new_page(width=595, height=842)
    text = (
        "## 4.1 Datasets\nWe evaluate on ETTh1 and Solar2025 benchmarks available at "
        "https://raw.githubusercontent.com/org/ts/main/solar2025.csv for long-term forecasting. " * 6
        if with_dataset_text
        else "This pure mathematical theory note proves a convex convergence theorem in Hilbert space. " * 6
    )
    page.insert_textbox(pymupdf.Rect(40, 40, 555, 400), text, fontsize=10)
    pix = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 220, 120), False)
    pix.clear_with(240)
    page.insert_image(pymupdf.Rect(60, 420, 480, 620), pixmap=pix)
    raw = doc.tobytes(expand=255)
    doc.close()
    return raw


def _make_client(tmp_path: Path, ai_responses: list[Any] | None = None):
    engine = create_db_engine(f"sqlite:///{tmp_path / 'api.db'}")
    init_db(engine)
    fake_ai = _FakeAI(ai_responses or [])
    app = create_pc_app(engine=engine, workspace_dir=tmp_path / "ws", ai_client=fake_ai, retry_wait_seconds=0.0)
    return TestClient(app, raise_server_exceptions=False), engine, fake_ai


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：传 PDF 挖掘入库、导入 .bib/.csv、分页查论文、一键去重、触发拉取 202
# ---------------------------------------------------------------------------


def test_tc_t33_ep_001_upload_pdf_extracts_dedups_and_persists(tmp_path: Path) -> None:
    """TC-T33-EP-001 [EP/正常输入] 上传合法 PDF 完成切分→独立 AI 提取→代码去重→保存与刷新清单。"""
    ai_reply = {
        "paper_id": "manual_any",
        "paper_title": "Solar Forecasting",
        "venue": "ICLR",
        "year": 2025,
        "has_dataset": True,
        "datasets": [
            {
                "name": "Solar2025",
                "aliases": ["Solar-2025"],
                "acquisition_type": "direct_download",
                "access_url": "https://raw.githubusercontent.com/org/ts/main/solar2025.csv",
                "access_method": "GitHub 直链下载 CSV",
                "source_repo": "",
                "evidence": "We evaluate on Solar2025 benchmarks.",
            }
        ],
    }
    client, engine, _ = _make_client(tmp_path, [ai_reply])

    resp = client.post(
        "/api/papers/upload-pdf",
        files={"file": ("paper.pdf", _valid_pdf_bytes(), "application/pdf")},
        data={"title": "Solar Forecasting", "venue": "ICLR", "year": "2025"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["section_chars"] > 0
    assert body["pending_total"] == 1
    assert body["extracted_datasets"][0]["name"] == "Solar2025"
    assert body["extracted_datasets"][0]["dedup_status"] == "inserted_pending"

    # 查询论文列表可回读刚上传的论文
    listed = client.get("/api/papers", params={"venue": "ICLR", "page": 1, "page_size": 10})
    assert listed.status_code == 200
    assert listed.json()["total"] == 1

    # 一键去重复检返回 clean
    dedup_resp = client.post("/api/datasets/dedup-check", json={"dry_run": True})
    assert dedup_resp.status_code == 200
    assert dedup_resp.json()["status"] == "clean"
    assert dedup_resp.json()["checked_datasets"] == 1
    engine.dispose()


@pytest.mark.parametrize(
    ("filename", "raw_bytes", "expected_new"),
    [
        (
            "cnki.bib",
            b"@article{a1, title={Time Series Study}, journal={AAAI}, year={2024}}\n@article{a2, title={Grid Load}, journal={KDD}, year={2025}}",
            2,
        ),
        (
            "wanfang.csv",
            "篇名,来源,年份\n电力负荷预测,计算机学报,2025\n".encode("utf-8"),
            1,
        ),
    ],
)
def test_tc_t33_ep_002_import_bib_and_csv_endpoints(
    tmp_path: Path,
    filename: str,
    raw_bytes: bytes,
    expected_new: int,
) -> None:
    """TC-T33-EP-002 [EP/正常输入] POST /api/papers/import 正常导入 .bib 与 .csv 并返回准确统计。"""
    client, engine, _ = _make_client(tmp_path)
    resp = client.post(
        "/api/papers/import",
        files={"file": (filename, raw_bytes, "text/plain")},
        data={"source_label": "cnki"},
    )
    assert resp.status_code == 200
    assert resp.json()["inserted_new"] == expected_new
    assert resp.json()["skipped_duplicate"] == 0
    engine.dispose()


@respx.mock
def test_tc_t33_ep_003_trigger_fetch_returns_202_accepted(tmp_path: Path) -> None:
    """TC-T33-EP-003 [EP/正常输入] POST /api/papers/fetch 受理合法学术源并返回 RFC 9110 202 Accepted。"""
    respx.get("https://api.openalex.org/works").mock(
        return_value=httpx.Response(200, json={"meta": {"next_cursor": None}, "results": []})
    )
    client, engine, _ = _make_client(tmp_path)
    resp = client.post(
        "/api/papers/fetch",
        json={"source_keys": ["openalex_iclr"], "keywords": ["time series forecasting"]},
    )
    assert resp.status_code == 202
    body = resp.json()
    assert body["status"] == "accepted"
    assert body["sources_count"] == 1
    assert body["job_id"].startswith("fetch_")
    engine.dispose()


# ---------------------------------------------------------------------------
# 2. [边界值分析 BVA] 分页边界、重跑不存在 paper_id 返回 404
# ---------------------------------------------------------------------------


def test_tc_t33_bva_001_papers_pagination_and_reextract_not_found_404(tmp_path: Path) -> None:
    """TC-T33-BVA-001 [BVA/正常与缺失] 论文分页边界 page=1,page_size=1 及不存在 paper_id 返回 RFC 9457 404。"""
    client, engine, _ = _make_client(tmp_path)
    bib = b"@article{p1, title={P1}, journal={ICLR}, year={2024}}\n@article{p2, title={P2}, journal={ICLR}, year={2025}}"
    client.post("/api/papers/import", files={"file": ("a.bib", bib, "text/plain")})

    p1 = client.get("/api/papers", params={"page": 1, "page_size": 1}).json()
    assert p1["total"] == 2 and len(p1["items"]) == 1

    not_found = client.post("/api/papers/nonexistent_id/extract")
    assert not_found.status_code == 404
    assert not_found.headers["content-type"].startswith("application/problem+json")
    assert not_found.json()["type"] == "urn:ts-mirror:problem:resource-not-found"
    engine.dispose()


# ---------------------------------------------------------------------------
# 3. [信息缺失] EP：缺失表单文件返回 422、无数据集论文不编造候选
# ---------------------------------------------------------------------------


def test_tc_t33_ep_004_missing_upload_file_returns_422_and_theory_pdf_yields_empty_candidates(tmp_path: Path) -> None:
    """TC-T33-EP-004 [EP/信息缺失] 缺失文件返回 RFC 9457 422；无数据集纯理论 PDF 返回空候选不补造。"""
    client, engine, fake_ai = _make_client(tmp_path)

    missing = client.post("/api/papers/upload-pdf")
    assert missing.status_code == 422
    assert missing.headers["content-type"].startswith("application/problem+json")

    theory_resp = client.post(
        "/api/papers/upload-pdf",
        files={"file": ("theory.pdf", _valid_pdf_bytes(with_dataset_text=False), "application/pdf")},
    )
    assert theory_resp.status_code == 200
    assert theory_resp.json()["extracted_datasets"] == []
    assert theory_resp.json()["pending_total"] == 0
    assert fake_ai.calls == []  # 无数据集信号或空切分时零多余入库
    engine.dispose()


# ---------------------------------------------------------------------------
# 4. [信息矛盾] DT 判定表：PDF 命中主干冲突、重复导入统计跳过、未知学术源阻断
# ---------------------------------------------------------------------------


def test_tc_t33_dt_001_upload_pdf_conflict_with_existing_master_reported_clearly(tmp_path: Path) -> None:
    """TC-T33-DT-001 [DT/信息矛盾] 上传 PDF 提取到已有别名 ETTh1 但 URL 冲突时跳过建库并回报冲突与已有 ID。"""
    ai_reply = {
        "paper_id": "manual_any",
        "paper_title": "Conflict Paper",
        "venue": "NeurIPS",
        "year": 2025,
        "has_dataset": True,
        "datasets": [
            {
                "name": "ETT-h1",
                "aliases": [],
                "acquisition_type": "direct_download",
                "access_url": "https://raw.githubusercontent.com/org/ts/main/solar2025.csv",
                "access_method": "冲突链接",
                "source_repo": "",
                "evidence": "We evaluate on ETTh1 benchmarks.",
            }
        ],
    }
    client, engine, _ = _make_client(tmp_path, [ai_reply])

    with Session(engine) as session:
        ds = Dataset(
            slug="etth1", name="ETTh1", normalized_name="etth1",
            acquisition_type="direct_download",
            access_url="https://github.com/zhouhaoyi/ETDataset/raw/main/ETTh1.csv",
            access_method="官方原链", status="downloaded",
            mirror_path="/ts_dataset_mirror/datasets/etth1/ETTh1.csv",
        )
        session.add(ds)
        session.commit()
        session.refresh(ds)
        session.add(DatasetAlias(dataset_id=ds.dataset_id, alias_name="ETT-h1", normalized_alias="etth1"))
        session.commit()
        existing_id = ds.dataset_id

    resp = client.post(
        "/api/papers/upload-pdf",
        files={"file": ("conflict.pdf", _valid_pdf_bytes(), "application/pdf")},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["extracted_datasets"][0]["dedup_status"] == "skipped_existing"
    assert body["extracted_datasets"][0]["existing_dataset_id"] == existing_id
    assert len(body["conflicts"]) == 1
    engine.dispose()


def test_tc_t33_dt_002_duplicate_bib_import_and_unknown_source_key_rejected(tmp_path: Path) -> None:
    """TC-T33-DT-002 [DT/信息矛盾] 重复导入同一 .bib 全部计入跳过；未知学术源返回 RFC 9457 422。"""
    client, engine, _ = _make_client(tmp_path)
    bib = b"@article{dup1, title={Same Paper}, journal={ICLR}, year={2024}}"
    r1 = client.post("/api/papers/import", files={"file": ("a.bib", bib, "text/plain")})
    r2 = client.post("/api/papers/import", files={"file": ("a.bib", bib, "text/plain")})
    assert r1.json()["inserted_new"] == 1
    assert r2.json()["inserted_new"] == 0 and r2.json()["skipped_duplicate"] == 1

    bad_src = client.post("/api/papers/fetch", json={"source_keys": ["nonexistent_venue"]})
    assert bad_src.status_code == 422
    assert bad_src.headers["content-type"].startswith("application/problem+json")
    engine.dispose()


# ---------------------------------------------------------------------------
# 5. [异常输出] EG 错误推测：伪装 HTML PDF 返回 400、非法导入后缀返回 422、AI 持续非法返回 422
# ---------------------------------------------------------------------------


def test_tc_t33_eg_001_fake_html_pdf_returns_rfc9457_400_invalid_pdf(tmp_path: Path) -> None:
    """TC-T33-EG-001 [EG/异常输出] 上传伪装 .pdf 的 HTML 错误页返回 RFC 9457 400 invalid-pdf。"""
    client, engine, _ = _make_client(tmp_path)
    fake_html = b"<html><body>403 Access Denied</body></html>" * 400
    resp = client.post(
        "/api/papers/upload-pdf",
        files={"file": ("fake.pdf", fake_html, "application/pdf")},
    )
    assert resp.status_code == 400
    assert resp.headers["content-type"].startswith("application/problem+json")
    assert resp.json()["type"] == "urn:ts-mirror:problem:invalid-pdf"
    engine.dispose()


def test_tc_t33_eg_002_unsupported_import_ext_and_ai_validation_failure_return_422(tmp_path: Path) -> None:
    """TC-T33-EG-002 [EG/异常输出] 上传非 .bib/.csv 后缀及 AI 连续 3 次非法输出均返回 RFC 9457 422。"""
    client, engine, _ = _make_client(tmp_path, ["{bad", "{bad", "{bad"])

    bad_ext = client.post("/api/papers/import", files={"file": ("papers.xml", b"<xml/>", "text/xml")})
    assert bad_ext.status_code == 422
    assert bad_ext.headers["content-type"].startswith("application/problem+json")

    bad_ai = client.post(
        "/api/papers/upload-pdf",
        files={"file": ("paper.pdf", _valid_pdf_bytes(), "application/pdf")},
    )
    assert bad_ai.status_code == 422
    assert bad_ai.headers["content-type"].startswith("application/problem+json")
    assert bad_ai.json()["type"] == "urn:ts-mirror:problem:validation-error"
    engine.dispose()


# ---------------------------------------------------------------------------
# 6. [服务超时] ST 状态转换：上传 PDF 挖掘触发 AI 连续超时返回 RFC 9457 504 + Retry-After
# ---------------------------------------------------------------------------


def test_tc_t33_st_001_upload_pdf_ai_timeout_returns_rfc9457_504_not_500(tmp_path: Path) -> None:
    """TC-T33-ST-001 [ST/服务超时] 模拟范围：TestClient 注入持续 ReadTimeout 的 FakeAI，不请求真实大模型。"""
    client, engine, fake_ai = _make_client(
        tmp_path,
        [httpx.ReadTimeout("t1"), httpx.ReadTimeout("t2"), httpx.ReadTimeout("t3")],
    )
    resp = client.post(
        "/api/papers/upload-pdf",
        files={"file": ("paper.pdf", _valid_pdf_bytes(), "application/pdf")},
    )
    assert len(fake_ai.calls) == 3
    assert resp.status_code == 504
    assert resp.headers["content-type"].startswith("application/problem+json")
    assert resp.headers.get("Retry-After") == "5"
    assert resp.json()["type"] == "urn:ts-mirror:problem:upstream-timeout"
    engine.dispose()


def test_tc_t33_st_002_reextract_existing_paper_and_status_filter_work(tmp_path: Path) -> None:
    """TC-T33-ST-002 [ST/正常输入] 对已上传论文调用 POST /api/papers/{paper_id}/extract 重跑并按 status 过滤查询。"""
    reply_1 = {
        "paper_id": "manual_any",
        "paper_title": "Reextract Study",
        "venue": "ICML",
        "year": 2025,
        "has_dataset": True,
        "datasets": [
            {
                "name": "Solar2025",
                "aliases": [],
                "acquisition_type": "direct_download",
                "access_url": "https://raw.githubusercontent.com/org/ts/main/solar2025.csv",
                "access_method": "GitHub 直链",
                "source_repo": "",
                "evidence": "We evaluate on Solar2025 benchmarks.",
            }
        ],
    }
    client, engine, _ = _make_client(tmp_path, [reply_1, reply_1])
    up = client.post(
        "/api/papers/upload-pdf",
        files={"file": ("re.pdf", _valid_pdf_bytes(), "application/pdf")},
        data={"title": "Reextract Study", "venue": "ICML", "year": "2025"},
    )
    assert up.status_code == 200
    paper_id = up.json()["paper_id"]

    # 重跑单篇提取：Solar2025 已被代码去重跳过
    rerun = client.post(f"/api/papers/{paper_id}/extract")
    assert rerun.status_code == 200
    assert rerun.json()["extracted_datasets"][0]["dedup_status"] == "skipped_existing"

    filtered = client.get("/api/papers", params={"status": "extracted"})
    assert filtered.status_code == 200
    assert filtered.json()["total"] == 1
    engine.dispose()


def test_tc_t33_dt_003_dedup_check_reports_duplicates_found(tmp_path: Path) -> None:
    """TC-T33-DT-003 [DT/信息矛盾] POST /api/datasets/dedup-check 存在跨条目归一化冲突时返回 duplicates_found。"""
    client, engine, _ = _make_client(tmp_path)
    with Session(engine) as session:
        session.add_all([
            Dataset(slug="x1", name="PEMS-08", normalized_name="raw_x1", acquisition_type="direct_download", access_method="u"),
            Dataset(slug="x2", name="pems_08", normalized_name="raw_x2", acquisition_type="direct_download", access_method="u"),
        ])
        session.commit()

    resp = client.post("/api/datasets/dedup-check")
    assert resp.status_code == 200
    assert resp.json()["status"] == "duplicates_found"
    assert len(resp.json()["duplicate_groups"]) == 1
    engine.dispose()


@respx.mock
def test_tc_t33_ep_005_fetch_papers_runs_full_auto_discovery_chain_and_logs(tmp_path: Path) -> None:
    """TC-T33-EP-005 [EP/端到端] POST /api/papers/fetch 自动串联拉取→PDF验真切分→独立AI提取→去重入库并写入实时日志。"""
    pdf_bytes = _valid_pdf_bytes(with_dataset_text=True)
    respx.get("https://api.openalex.org/works").mock(
        return_value=httpx.Response(
            200,
            json={
                "meta": {"next_cursor": None},
                "results": [
                    {
                        "id": "https://openalex.org/W999001",
                        "title": "Auto Discovery Time Series Paper",
                        "publication_year": 2025,
                        "type": "article",
                        "doi": "https://doi.org/10.1234/auto-ts-2025",
                        "best_oa_location": {"pdf_url": "https://files.example.org/auto_ts.pdf"},
                    }
                ],
            },
        )
    )
    respx.get("https://files.example.org/auto_ts.pdf").mock(
        return_value=httpx.Response(200, content=pdf_bytes, headers={"content-type": "application/pdf"})
    )

    ai_reply = {
        "paper_id": "oa_W999001",
        "paper_title": "Auto Discovery Time Series Paper",
        "venue": "ICLR",
        "year": 2025,
        "has_dataset": True,
        "datasets": [
            {
                "name": "SolarAuto2025",
                "aliases": ["Solar-Auto"],
                "acquisition_type": "direct_download",
                "access_url": "https://raw.githubusercontent.com/org/ts/main/solar2025.csv",
                "access_method": "GitHub 直链下载 CSV",
                "source_repo": "",
                "evidence": "We evaluate on Solar2025 benchmarks.",
            }
        ],
    }
    client, engine, _ = _make_client(tmp_path, [ai_reply])

    resp = client.post(
        "/api/papers/fetch",
        json={"source_keys": ["openalex_iclr"], "keywords": ["time series forecasting"]},
    )
    assert resp.status_code == 202

    with Session(engine) as session:
        ds = session.exec(select(Dataset).where(Dataset.name == "SolarAuto2025")).first()
        assert ds is not None
        assert ds.status == "pending"

    logs = list(client.app.state.pipeline_logs)
    assert any("openalex_iclr" in line for line in logs)
    assert any("SolarAuto2025" in line for line in logs)
    engine.dispose()
