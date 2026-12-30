"""T7.1 实验室只读清单同步、本地差集比对与别名精准检索测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块 + 离线只读一致性与缓存降级高风险链路（目标 13+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import ast
import json
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from lab_app.catalog_service import LabCatalogService
from lab_app.main import LAB_DEFAULT_HOST, LAB_DEFAULT_PORT, assert_loopback_host, create_lab_app
from shared.openlist_client import RemoteFileMeta, StorageAdapter, StorageError


def _sample_catalog_bytes(extra_items: list[dict[str, Any]] | None = None) -> bytes:
    datasets = [
        {
            "dataset_id": 12,
            "slug": "etth1",
            "name": "ETTh1",
            "normalized_name": "etth1",
            "aliases": ["ETT-h1", "Electricity Transformer Hourly 1"],
            "normalized_aliases": ["etth1", "electricitytransformerhourly1"],
            "acquisition_type": "direct_download",
            "access_url": "https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETTh1.csv",
            "access_method": "GitHub 直链 CSV",
            "status": "downloaded",
            "mirror_path": "/ts_dataset_mirror/datasets/etth1/ETTh1.csv",
            "downloaded_at": "2026-12-30 10:25:18",
            "file_size": 2589657,
            "sha256": "a" * 64,
            "domain": "能源与电力",
            "summary": "地区电力变压器每小时油温及六项电力负荷多变量基准时间序列数据集。",
            "source_papers": [],
            "updated_at": "2026-12-30 10:25:18",
        },
        {
            "dataset_id": 15,
            "slug": "traffic",
            "name": "Traffic",
            "normalized_name": "traffic",
            "aliases": ["PeMS-Traffic"],
            "normalized_aliases": ["pemstraffic"],
            "acquisition_type": "direct_download",
            "access_url": "https://files.example.org/traffic.csv",
            "access_method": "官方直链 CSV",
            "status": "downloaded",
            "mirror_path": "/ts_dataset_mirror/datasets/traffic/traffic.csv",
            "downloaded_at": "2026-12-30 11:00:00",
            "file_size": 134217728,
            "sha256": "b" * 64,
            "domain": "智能交通",
            "summary": "加州高速公路多传感器每小时道路占有率时间序列预测基准数据集。",
            "source_papers": [],
            "updated_at": "2026-12-30 11:00:00",
        },
        {
            "dataset_id": 18,
            "slug": "pending_solar",
            "name": "PendingSolar",
            "normalized_name": "pendingsolar",
            "aliases": [],
            "normalized_aliases": [],
            "acquisition_type": "code_build",
            "access_url": "https://github.com/org/solar.git",
            "access_method": "Git 构建",
            "status": "pending",
            "mirror_path": "",
            "downloaded_at": "1970-01-01 00:00:00",
            "file_size": 0,
            "sha256": "",
            "domain": "待补全",
            "summary": "",
            "source_papers": [],
            "updated_at": "2026-12-30 11:10:00",
        },
    ]
    if extra_items:
        datasets.extend(extra_items)
    payload = {
        "schema_version": "1.0",
        "generated_at": "2026-12-30T14:00:00Z",
        "total_datasets": len(datasets),
        "downloaded_count": sum(1 for d in datasets if d["status"] == "downloaded"),
        "datasets": datasets,
    }
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


class _FakeOpenList(StorageAdapter):
    def __init__(self, catalog_bytes: bytes | None = None) -> None:
        self.catalog_bytes = catalog_bytes if catalog_bytes is not None else _sample_catalog_bytes()
        self.download_calls = 0
        self.fail_sequence: list[BaseException] = []
        self.always_timeout = False

    def authenticate(self) -> str:
        if self.always_timeout:
            raise TimeoutError("openlist auth timeout")
        return "lab-tok"

    def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> RemoteFileMeta:
        raise AssertionError("lab_app 严禁写网盘")

    def get_meta(self, remote_path: str) -> RemoteFileMeta:
        return RemoteFileMeta(name=Path(remote_path).name, path=remote_path, size=len(self.catalog_bytes), is_dir=False)

    def list_dir(self, remote_dir: str) -> list[RemoteFileMeta]:
        return []

    def download_to(self, remote_path: str, local_dest: Path) -> Path:
        self.download_calls += 1
        if self.always_timeout:
            raise TimeoutError("openlist catalog download timeout")
        if self.fail_sequence:
            exc = self.fail_sequence.pop(0)
            raise exc
        local_dest.parent.mkdir(parents=True, exist_ok=True)
        local_dest.write_bytes(self.catalog_bytes)
        return local_dest

    def remove_path(self, remote_dir: str, names: list[str]) -> None:
        raise AssertionError("lab_app 严禁删网盘")


@pytest.fixture
def env(tmp_path: Path):
    storage = _FakeOpenList()
    cache_dir = tmp_path / "lab_cache"
    app = create_lab_app(storage=storage, cache_dir=cache_dir, retry_wait_seconds=0.0)
    client = TestClient(app)
    return {"storage": storage, "cache_dir": cache_dir, "app": app, "client": client}


# ---------------------------------------------------------------------------
# 1. [正常输入] EP：全量清单与刷新、差集比对、别名/中文检索、多键查询、OpenAPI 与只读隔离
# ---------------------------------------------------------------------------


def test_tc_t71_ep_001_datasets_list_matches_catalog_caches_and_supports_refresh(env: dict[str, Any]) -> None:
    """TC-T71-EP-001 [EP/正常输入] GET /api/datasets 默认仅返已下载项、支持 status=all、TTL 缓存命中及 refresh=true 强刷。"""
    client: TestClient = env["client"]
    storage: _FakeOpenList = env["storage"]

    r1 = client.get("/api/datasets")
    assert r1.status_code == 200
    body1 = r1.json()
    assert body1["total"] == 2
    assert {d["name"] for d in body1["items"]} == {"ETTh1", "Traffic"}
    assert storage.download_calls == 1

    # 二次不强刷走本地缓存，零重复 OpenList 请求
    r2 = client.get("/api/datasets?status=all")
    assert r2.status_code == 200
    assert r2.json()["total"] == 3
    assert storage.download_calls == 1

    # refresh=true 强制直连拉取最新 catalog.json
    r3 = client.get("/api/datasets?refresh=true")
    assert r3.status_code == 200
    assert storage.download_calls == 2


def test_tc_t71_ep_002_diff_endpoint_computes_exact_missing_datasets(env: dict[str, Any]) -> None:
    """TC-T71-EP-002 [EP/正常输入] POST /api/datasets/diff 传入 ['ETTh1'] 精准返回已存在与缺失的 Traffic。"""
    resp = env["client"].post("/api/datasets/diff", json={"local_dataset_names": ["ETTh1"], "refresh": False})
    assert resp.status_code == 200
    body = resp.json()
    assert body["already_present"] == ["ETTh1"]
    assert [m["name"] for m in body["missing_locally"]] == ["Traffic"]
    assert body["unknown_in_mirror"] == []


def test_tc_t71_ep_003_search_by_alias_and_chinese_domain_plus_multi_key_lookup(env: dict[str, Any]) -> None:
    """TC-T71-EP-003 [EP/正常输入] 检索别名 ETT-h1 与中文领域毫秒命中；详情接口支持 ID/slug/name/alias 任意查询。"""
    client: TestClient = env["client"]

    s_alias = client.get("/api/datasets/search", params={"q": "ETT-h1"})
    assert s_alias.status_code == 200
    sb = s_alias.json()
    assert sb["exact_match"] is True
    assert sb["matches"][0]["name"] == "ETTh1"
    assert sb["matches"][0]["matched_by"] == "normalized_alias"
    assert sb["matches"][0]["pull_endpoint"] == "/api/datasets/etth1/pull"
    assert sb["matches"][0]["download_endpoint"] == "/api/datasets/etth1/download"

    s_domain = client.get("/api/datasets/search", params={"q": "智能交通"})
    assert s_domain.status_code == 200
    assert s_domain.json()["matches"][0]["name"] == "Traffic"

    for key in ("12", "etth1", "ETTh1", "ett-h1"):
        one = client.get(f"/api/datasets/{key}")
        assert one.status_code == 200
        assert one.json()["dataset_id"] == 12


def test_tc_t71_ep_004_openapi_health_loopback_enforcement_and_zero_pc_app_import(env: dict[str, Any]) -> None:
    """TC-T71-EP-004 [EP/正常输入] /docs、/openapi.json、/api/health 合规；强制 127.0.0.1:8100 且零依赖 pc_app。"""
    client: TestClient = env["client"]
    assert client.get("/docs").status_code == 200
    spec = client.get("/openapi.json")
    assert spec.status_code == 200
    assert "/api/datasets/diff" in spec.json()["paths"]

    health = client.get("/api/health")
    assert health.status_code == 200
    assert health.json()["openlist_connected"] is True
    assert health.json()["downloaded_datasets_count"] == 2

    assert LAB_DEFAULT_HOST == "127.0.0.1"
    assert LAB_DEFAULT_PORT == 8100
    with pytest.raises(ValueError, match="127.0.0.1|loopback"):
        assert_loopback_host("0.0.0.0")

    # 静态 AST 审计：lab_app 下任何模块严禁 import pc_app
    lab_dir = Path(__file__).resolve().parents[2] / "lab_app"
    for py_file in lab_dir.rglob("*.py"):
        src = py_file.read_text(encoding="utf-8")
        if not src.strip():
            continue
        tree = ast.parse(src)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                assert all(not a.name.startswith("pc_app") for a in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith("pc_app")


# ---------------------------------------------------------------------------
# 2. [信息缺失 & 边界值 BVA] 空关键词/无命中返回空列表、空差集返回全量待拉取、不存在 ID 返 404
# ---------------------------------------------------------------------------


def test_tc_t71_ep_005_empty_query_and_empty_diff_list_never_fabricate(env: dict[str, Any]) -> None:
    """TC-T71-EP-005 [EP/信息缺失] 空关键词与未命中查询返回空 matches；空本地列表 diff 返回全部已下载项。"""
    client: TestClient = env["client"]
    assert client.get("/api/datasets/search", params={"q": ""}).json()["matches"] == []
    assert client.get("/api/datasets/search", params={"q": "NonExistentXYZ"}).json()["matches"] == []

    diff = client.post("/api/datasets/diff", json={"local_dataset_names": []}).json()
    assert diff["already_present"] == []
    assert len(diff["missing_locally"]) == 2


def test_tc_t71_bva_001_unknown_dataset_key_returns_rfc9457_404(env: dict[str, Any]) -> None:
    """TC-T71-BVA-001 [BVA/边界] 查询不存在的数据集名或 ID 返回 RFC 9457 404。"""
    resp = env["client"].get("/api/datasets/nonexistent_999")
    assert resp.status_code == 404
    assert resp.headers["content-type"].startswith("application/problem+json")


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：差集含同数据集冲突重复别名与未知本地名时归一化消歧并显式标注
# ---------------------------------------------------------------------------


def test_tc_t71_dt_001_diff_disambiguates_duplicate_aliases_and_flags_unknowns(env: dict[str, Any]) -> None:
    """TC-T71-DT-001 [DT/信息矛盾] 差集请求同时含 ['ETTh1', 'ett_h1', 'MyCustomSet'] 时去重归并并报告冲突重复与未知项。"""
    resp = env["client"].post(
        "/api/datasets/diff",
        json={"local_dataset_names": ["ETTh1", "ett_h1", "MyCustomSet"]},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["already_present"] == ["ETTh1"]
    assert body["unknown_in_mirror"] == ["MyCustomSet"]
    assert len(body["duplicate_local_inputs"]) == 1
    assert body["duplicate_local_inputs"][0]["canonical_name"] == "ETTh1"


# ---------------------------------------------------------------------------
# 4. [异常输出] EG 错误推测：损坏 catalog.json 拦截返 502 且绝不覆盖破坏已有有效缓存
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "corrupt_payload",
    [
        b"{not valid json",
        b'{"schema_version": "1.0"}',
        b"",
    ],
)
def test_tc_t71_eg_001_corrupt_remote_catalog_returns_502_and_preserves_valid_cache(
    env: dict[str, Any], corrupt_payload: bytes
) -> None:
    """TC-T71-EG-001 [EG/异常输出] 远端拉回损坏/缺字段/空字节 catalog.json 时拦截返 RFC 9457 502 并保留有效缓存。"""
    client: TestClient = env["client"]
    storage: _FakeOpenList = env["storage"]

    # 先正常加载建立有效缓存
    assert client.get("/api/datasets").status_code == 200

    # 模拟远端 catalog.json 损坏并强制刷新 -> 502
    storage.catalog_bytes = corrupt_payload
    bad = client.get("/api/datasets?refresh=true")
    assert bad.status_code == 502
    assert bad.headers["content-type"].startswith("application/problem+json")
    assert bad.json()["type"] == "urn:ts-mirror:problem:openlist-gateway-error"

    # 不强制刷新时，原有有效缓存毫发无损仍可读
    cached = client.get("/api/datasets")
    assert cached.status_code == 200
    assert cached.json()["total"] == 2


# ---------------------------------------------------------------------------
# 5. [服务超时] ST 状态转换：模拟范围：FakeOpenList 模拟拉取 catalog.json 超时，不请求真实网盘
# ---------------------------------------------------------------------------


def test_tc_t71_st_001_refresh_timeout_falls_back_to_valid_cache_with_degraded_flag(env: dict[str, Any]) -> None:
    """TC-T71-ST-001 [ST/服务超时] 模拟范围：已有缓存下 ?refresh=true 连续3次超时→降级返回旧缓存并标明 degraded。"""
    client: TestClient = env["client"]
    storage: _FakeOpenList = env["storage"]
    assert client.get("/api/datasets").status_code == 200
    storage.download_calls = 0

    storage.always_timeout = True
    resp = client.get("/api/datasets?refresh=true")
    assert resp.status_code == 200
    assert storage.download_calls == 3  # 精准重试 3 次后降级
    body = resp.json()
    assert body["degraded_from_cache"] is True
    assert "超时" in body["degraded_reason"]
    assert body["total"] == 2


def test_tc_t71_st_002_cold_start_timeout_without_cache_returns_504(tmp_path: Path) -> None:
    """TC-T71-ST-002 [ST/服务超时] 模拟范围：冷启动无本地缓存且 OpenList 连续3次超时→返回 RFC 9457 504。"""
    storage = _FakeOpenList()
    storage.always_timeout = True
    app = create_lab_app(storage=storage, cache_dir=tmp_path / "cold", retry_wait_seconds=0.0)
    resp = TestClient(app).get("/api/datasets")
    assert resp.status_code == 504
    assert storage.download_calls == 3
    assert resp.headers["content-type"].startswith("application/problem+json")


def test_tc_t71_st_003_transient_timeout_recovers_on_third_attempt(env: dict[str, Any]) -> None:
    """TC-T71-ST-003 [ST/服务超时] 模拟范围：前2次抛 TimeoutError、第3次恢复→成功拉新且 degraded_from_cache=False。"""
    storage: _FakeOpenList = env["storage"]
    storage.fail_sequence = [TimeoutError("t1"), TimeoutError("t2")]
    resp = env["client"].get("/api/datasets?refresh=true")
    assert resp.status_code == 200
    assert storage.download_calls == 3
    assert resp.json()["degraded_from_cache"] is False
