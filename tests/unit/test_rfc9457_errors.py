"""T0.1 RFC 9457 异常基座与离线静态库测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：普通接口与核心异常基础设施（基线 6-15 条 + 高风险基础设施加成 → 目标 20+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、EG（错误推测）。
"""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI, HTTPException, Response
from fastapi.testclient import TestClient
from pydantic import BaseModel, Field

from shared.errors import (
    DuplicateDatasetProblem,
    InvalidPdfProblem,
    OpenListGatewayProblem,
    ResourceNotFoundProblem,
    StagingNotEmptyProblem,
    UpstreamProxyProblem,
    UpstreamTimeoutProblem,
    ValidationProblem,
    register_problem_handlers,
)

VENDOR_DIR = Path(__file__).resolve().parents[2] / "shared" / "static" / "vendor"
REQUIRED_VENDOR_FILES = [
    "htmx.min.js",
    "htmx-sse.min.js",
    "alpine.min.js",
    "lucide.min.js",
    "dagre.min.js",
    "ansi_up.min.js",
    "highlight.min.js",
]


class _CreatePayload(BaseModel):
    name: str = Field(..., min_length=1, max_length=64)
    port: int = Field(..., ge=1, le=65535)


def _build_test_app() -> FastAPI:
    app = FastAPI()
    register_problem_handlers(app)

    @app.post("/items", status_code=201)
    def create_item(payload: _CreatePayload) -> dict[str, object]:
        return {"saved": payload.name, "port": payload.port}

    @app.delete("/items/{item_id}", status_code=204)
    def delete_item(item_id: int) -> Response:
        return Response(status_code=204)

    @app.get("/err/http-403")
    def http_403() -> None:
        raise HTTPException(status_code=403, detail="仅限本机回环访问")

    @app.get("/err/problem/{kind}")
    def raise_problem(kind: str, file_count: int = 2, detail: str | None = "默认详情") -> None:
        mapping = {
            "invalid-pdf": InvalidPdfProblem(detail=detail),
            "not-found": ResourceNotFoundProblem(detail=detail),
            "duplicate": DuplicateDatasetProblem(
                detail=detail,
                existing_dataset_id=12,
                existing_name="ETTh1",
                requires_confirmation=True,
            ),
            "validation": ValidationProblem(detail=detail, errors=[{"loc": ["body", "name"], "msg": "bad"}]),
            "proxy": UpstreamProxyProblem(detail=detail),
            "openlist": OpenListGatewayProblem(detail=detail),
            "staging": StagingNotEmptyProblem(
                detail=detail,
                staging_dir="workspace_data/staging_datasets",
                file_count=file_count,
            ),
            "timeout": UpstreamTimeoutProblem(detail=detail, retryable=True),
        }
        raise mapping[kind]

    @app.get("/err/minimal-pdf")
    def minimal_pdf() -> None:
        raise InvalidPdfProblem()

    @app.get("/err/raw/{exc_kind}")
    def raw_crash(exc_kind: str) -> None:
        if exc_kind == "runtime":
            raise RuntimeError("SECRET_DB_PASSWORD_LEAK")
        if exc_kind == "key":
            raise KeyError("INTERNAL_SECRET_KEY")
        raise ZeroDivisionError("division by zero internal")

    @app.get("/err/timeout/{timeout_kind}")
    def upstream_timeout(timeout_kind: str) -> None:
        if timeout_kind == "stdlib":
            raise TimeoutError("socket timed out")
        if timeout_kind == "connect":
            raise httpx.ConnectTimeout("proxy connect timeout")
        raise httpx.ReadTimeout("proxy read timeout")

    return app


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：RFC 9110 成功语义 & 全部 8 种 RFC 9457 Problem Type
# ---------------------------------------------------------------------------


def test_tc_t01_ep_001_normal_rfc9110_201_and_204_success() -> None:
    """TC-T01-EP-001 [EP/正常输入] 正常创建返回 201 与保存数据，删除返回 204 无响应体。"""
    client = TestClient(_build_test_app(), raise_server_exceptions=False)

    created = client.post("/items", json={"name": "ETTh1", "port": 7890})
    assert created.status_code == 201
    assert created.json() == {"saved": "ETTh1", "port": 7890}

    deleted = client.delete("/items/1")
    assert deleted.status_code == 204
    assert deleted.content == b""


@pytest.mark.parametrize(
    ("kind", "expected_status", "expected_type", "expected_title"),
    [
        ("invalid-pdf", 400, "urn:ts-mirror:problem:invalid-pdf", "Invalid PDF File"),
        ("not-found", 404, "urn:ts-mirror:problem:resource-not-found", "Resource Not Found"),
        ("duplicate", 409, "urn:ts-mirror:problem:duplicate-dataset", "Dataset Already Exists"),
        ("validation", 422, "urn:ts-mirror:problem:validation-error", "Validation Error"),
        ("proxy", 502, "urn:ts-mirror:problem:upstream-proxy-error", "Upstream Proxy Error"),
        ("openlist", 502, "urn:ts-mirror:problem:openlist-gateway-error", "OpenList Gateway Error"),
        ("staging", 503, "urn:ts-mirror:problem:staging-not-empty", "Staging Directory Not Empty"),
        ("timeout", 504, "urn:ts-mirror:problem:upstream-timeout", "Upstream Service Timeout"),
    ],
)
def test_tc_t01_ep_002_all_8_rfc9457_problem_types(
    kind: str,
    expected_status: int,
    expected_type: str,
    expected_title: str,
) -> None:
    """TC-T01-EP-002 [EP/正常输入] 覆盖全部 8 种标准 RFC 9457 Problem 映射与 MIME 头。"""
    client = TestClient(_build_test_app(), raise_server_exceptions=False)

    resp = client.get(f"/err/problem/{kind}")
    assert resp.status_code == expected_status
    assert resp.headers["content-type"].startswith("application/problem+json")
    body = resp.json()
    assert body["type"] == expected_type
    assert body["title"] == expected_title
    assert body["status"] == expected_status
    assert body["instance"] == f"/err/problem/{kind}"


def test_tc_t01_ep_003_openapi_documents_problem_schema() -> None:
    """TC-T01-EP-003 [EP/正常输入] FastAPI 自动生成的 OpenAPI 3.1 声明 Problem 与 422 规范。"""
    client = TestClient(_build_test_app(), raise_server_exceptions=False)
    schema = client.get("/openapi.json").json()
    assert "Problem" in schema["components"]["schemas"]
    assert "HTTPValidationError" in schema["components"]["schemas"]
    resp_422 = schema["paths"]["/items"]["post"]["responses"]["422"]["content"]
    assert "application/problem+json" in resp_422


# ---------------------------------------------------------------------------
# 2. [信息缺失] EP/BVA：缺省可选字段不编造虚假数据
# ---------------------------------------------------------------------------


def test_tc_t01_ep_004_missing_optional_fields_never_fabricated() -> None:
    """TC-T01-EP-004 [EP/信息缺失] 省略 detail 与扩展字段时，不补造无关业务字段。"""
    client = TestClient(_build_test_app(), raise_server_exceptions=False)

    resp = client.get("/err/minimal-pdf")
    assert resp.status_code == 400
    body = resp.json()
    assert body["type"] == "urn:ts-mirror:problem:invalid-pdf"
    assert body["instance"] == "/err/minimal-pdf"
    assert body.get("detail") in (None, "")
    assert "existing_dataset_id" not in body
    assert "staging_dir" not in body


def test_tc_t01_ep_005_missing_request_body_fields_returns_rfc9457_422() -> None:
    """TC-T01-EP-005 [EP/信息缺失] 提交缺失必填字段请求体时由 422 Problem 拦截不补默认值。"""
    client = TestClient(_build_test_app(), raise_server_exceptions=False)

    resp = client.post("/items", json={})
    assert resp.status_code == 422
    assert resp.headers["content-type"].startswith("application/problem+json")
    body = resp.json()
    assert body["type"] == "urn:ts-mirror:problem:validation-error"
    assert len(body["errors"]) == 2


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：冲突实体指明与需要用户确认标识
# ---------------------------------------------------------------------------


def test_tc_t01_dt_001_conflict_409_carries_existing_entity_and_confirm_flag() -> None:
    """TC-T01-DT-001 [DT/信息矛盾] 409 冲突返回已有 ID/名称及 requires_confirmation=True。"""
    client = TestClient(_build_test_app(), raise_server_exceptions=False)

    resp = client.get("/err/problem/duplicate", params={"detail": "ETTh1 撞库冲突"})
    assert resp.status_code == 409
    body = resp.json()
    assert body["existing_dataset_id"] == 12
    assert body["existing_name"] == "ETTh1"
    assert body["requires_confirmation"] is True
    assert body["detail"] == "ETTh1 撞库冲突"


@pytest.mark.parametrize("file_count", [0, 1, 999])
def test_tc_t01_bva_001_staging_file_count_boundaries_and_utf8_length(file_count: int) -> None:
    """TC-T01-BVA-001 [BVA/信息矛盾] 暂存目录冲突计数边界 (0/1/999) 及中文 UTF-8 content-length 一致。"""
    client = TestClient(_build_test_app(), raise_server_exceptions=False)

    resp = client.get(
        "/err/problem/staging",
        params={"file_count": file_count, "detail": "暂存目录未清空，请确认清理！"},
    )
    assert resp.status_code == 503
    assert int(resp.headers["content-length"]) == len(resp.content)
    assert resp.json()["file_count"] == file_count


# ---------------------------------------------------------------------------
# 4. [异常输出] EG 错误推测：未捕获裸异常/HTTPException/非法 JSON 被拦截修正
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("exc_kind", "secret"),
    [
        ("runtime", "SECRET_DB_PASSWORD_LEAK"),
        ("key", "INTERNAL_SECRET_KEY"),
        ("zero", "division by zero internal"),
    ],
)
def test_tc_t01_eg_001_raw_unhandled_exceptions_sanitized_to_500(exc_kind: str, secret: str) -> None:
    """TC-T01-EG-001 [EG/异常输出] 未捕获裸异常均被修正为 500 RFC 9457 且零敏感信息泄漏。"""
    client = TestClient(_build_test_app(), raise_server_exceptions=False)

    resp = client.get(f"/err/raw/{exc_kind}")
    assert resp.status_code == 500
    assert resp.headers["content-type"].startswith("application/problem+json")
    body = resp.json()
    assert body["type"] == "urn:ts-mirror:problem:internal-error"
    assert body["title"] == "Internal Server Error"
    assert secret not in resp.text


def test_tc_t01_eg_002_starlette_http_exception_and_malformed_json_body() -> None:
    """TC-T01-EG-002 [EG/异常输出] Starlette HTTPException 与损坏 JSON 均转为标准 Problem。"""
    client = TestClient(_build_test_app(), raise_server_exceptions=False)

    forbidden = client.get("/err/http-403")
    assert forbidden.status_code == 403
    assert forbidden.headers["content-type"].startswith("application/problem+json")
    assert forbidden.json()["detail"] == "仅限本机回环访问"

    bad_json = client.post("/items", content=b"{invalid json", headers={"content-type": "application/json"})
    assert bad_json.status_code == 422
    assert bad_json.headers["content-type"].startswith("application/problem+json")


# ---------------------------------------------------------------------------
# 5. [服务超时] EP/EG：三类超时统一回退 504 + Retry-After
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("timeout_kind", ["stdlib", "connect", "read"])
def test_tc_t01_eg_003_service_timeout_variants_return_504_retry_after(timeout_kind: str) -> None:
    """TC-T01-EG-003 [EG/服务超时] 模拟范围：FastAPI TestClient 测试路由人工抛出三类超时异常，不访问外网。"""
    client = TestClient(_build_test_app(), raise_server_exceptions=False)

    resp = client.get(f"/err/timeout/{timeout_kind}")
    assert resp.status_code == 504
    assert resp.headers["content-type"].startswith("application/problem+json")
    assert resp.headers.get("Retry-After") == "5"
    body = resp.json()
    assert body["type"] == "urn:ts-mirror:problem:upstream-timeout"
    assert body["retryable"] is True
    assert body["instance"] == f"/err/timeout/{timeout_kind}"


# ---------------------------------------------------------------------------
# 6. [门禁补充] 离线静态资源完备性与零外网 CDN 校验
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("filename", REQUIRED_VENDOR_FILES)
def test_tc_t01_ep_006_offline_vendor_asset_valid(filename: str) -> None:
    """TC-T01-EP-006 [EP/门禁校验] 每份离线前端静态库均完整落盘且大小合规。"""
    asset = VENDOR_DIR / filename
    assert asset.exists(), f"缺少离线静态库: {filename}"
    assert asset.stat().st_size > 1024, f"离线静态库为空或损坏: {filename}"
