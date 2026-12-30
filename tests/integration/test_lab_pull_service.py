"""T7.2 实验室免翻墙 SVIP 高速拉取、SHA256 原子落盘、断点续传与独立首页测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块 + 核心高风险文件完整性校验与原子落盘链路（目标 13+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from lab_app.main import create_lab_app
from shared.openlist_client import RemoteFileMeta, StorageAdapter

CSV_PAYLOAD = b"date,HUFL,OT\n2016-07-01 00:00:00,5.827,30.531\n2016-07-01 01:00:00,5.693,27.787\n"
CSV_SHA256 = hashlib.sha256(CSV_PAYLOAD).hexdigest()


def _catalog_bytes() -> bytes:
    return json.dumps(
        {
            "schema_version": "1.0",
            "generated_at": "2026-12-30T14:00:00Z",
            "total_datasets": 2,
            "downloaded_count": 1,
            "datasets": [
                {
                    "dataset_id": 12,
                    "slug": "etth1",
                    "name": "ETTh1",
                    "normalized_name": "etth1",
                    "aliases": ["ETT-h1"],
                    "normalized_aliases": ["etth1"],
                    "acquisition_type": "direct_download",
                    "access_url": "https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETTh1.csv",
                    "access_method": "GitHub 直链 CSV",
                    "status": "downloaded",
                    "mirror_path": "/ts_dataset_mirror/datasets/etth1/ETTh1.csv",
                    "downloaded_at": "2026-12-30 10:25:18",
                    "file_size": len(CSV_PAYLOAD),
                    "sha256": CSV_SHA256,
                    "domain": "能源与电力",
                    "summary": "电力变压器每小时油温与负荷多变量基准时间序列数据集。",
                    "source_papers": [],
                    "updated_at": "2026-12-30 10:25:18",
                },
                {
                    "dataset_id": 19,
                    "slug": "pending_one",
                    "name": "PendingOne",
                    "normalized_name": "pendingone",
                    "aliases": [],
                    "normalized_aliases": [],
                    "acquisition_type": "direct_download",
                    "access_url": "https://a.org/p.csv",
                    "access_method": "direct",
                    "status": "pending",
                    "mirror_path": "",
                    "downloaded_at": "1970-01-01 00:00:00",
                    "file_size": 0,
                    "sha256": "",
                    "domain": "待补全",
                    "summary": "",
                    "source_papers": [],
                    "updated_at": "2026-12-30 10:25:18",
                },
            ],
        },
        ensure_ascii=False,
    ).encode("utf-8")


class _FakeOpenList(StorageAdapter):
    def __init__(self, *, entity_bytes: bytes = CSV_PAYLOAD) -> None:
        self.catalog_bytes = _catalog_bytes()
        self.entity_bytes = entity_bytes
        self.entity_download_calls = 0
        self.entity_fail_sequence: list[BaseException] = []
        self.entity_always_timeout = False

    def authenticate(self) -> str:
        return "lab-tok"

    def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> RemoteFileMeta:
        raise AssertionError("readonly")

    def get_meta(self, remote_path: str) -> RemoteFileMeta:
        data = self.catalog_bytes if remote_path.endswith("catalog.json") else self.entity_bytes
        return RemoteFileMeta(name=Path(remote_path).name, path=remote_path, size=len(data), is_dir=False)

    def list_dir(self, remote_dir: str) -> list[RemoteFileMeta]:
        return []

    def download_to(self, remote_path: str, local_dest: Path) -> Path:
        local_dest.parent.mkdir(parents=True, exist_ok=True)
        if remote_path.endswith("catalog.json"):
            local_dest.write_bytes(self.catalog_bytes)
            return local_dest
        self.entity_download_calls += 1
        if self.entity_always_timeout:
            local_dest.write_bytes(b"partial-dirty-bytes")
            raise httpx.ReadTimeout("stream read interrupted mid-transfer")
        if self.entity_fail_sequence:
            local_dest.write_bytes(b"partial-retry")
            raise self.entity_fail_sequence.pop(0)
        local_dest.write_bytes(self.entity_bytes)
        return local_dest

    def remove_path(self, remote_dir: str, names: list[str]) -> None:
        raise AssertionError("readonly")


@pytest.fixture
def env(tmp_path: Path):
    storage = _FakeOpenList()
    app = create_lab_app(storage=storage, cache_dir=tmp_path / "cache", retry_wait_seconds=0.0)
    client = TestClient(app)
    return {"storage": storage, "app": app, "client": client, "out_dir": tmp_path / "lab_out"}


# ---------------------------------------------------------------------------
# 1. [正常输入] EP：原子落盘 + SHA256 校验 + 幂等秒级跳过 + 206 断点续传 + 独立只读首页
# ---------------------------------------------------------------------------


def test_tc_t72_ep_001_pull_atomic_sha256_verified_and_second_pull_skips_idempotently(env: dict[str, Any]) -> None:
    """TC-T72-EP-001 [EP/正常输入] 写 .part→核验 file_size 与 SHA256→原子改名落盘；二次拉取校验一致秒跳过零重下。"""
    client: TestClient = env["client"]
    storage: _FakeOpenList = env["storage"]
    out_dir: Path = env["out_dir"]

    r1 = client.post("/api/datasets/ett-h1/pull", json={"target_dir": str(out_dir), "overwrite": False, "verify_sha256": True})
    assert r1.status_code == 200
    body1 = r1.json()
    saved = Path(body1["saved_path"])
    assert saved.is_file() and saved.read_bytes() == CSV_PAYLOAD
    assert not (out_dir / "ETTh1.csv.part").exists()
    assert body1["sha256_verified"] is True
    assert body1["skipped_already_valid"] is False
    assert storage.entity_download_calls == 1

    # 二次拉取（overwrite=False 且 SHA256 一致）→ 秒级跳过，零额外下载
    r2 = client.post("/api/datasets/ett-h1/pull", json={"target_dir": str(out_dir), "overwrite": False, "verify_sha256": True})
    assert r2.status_code == 200
    assert r2.json()["skipped_already_valid"] is True
    assert storage.entity_download_calls == 1


def test_tc_t72_ep_002_stream_download_supports_full_200_and_range_206(env: dict[str, Any]) -> None:
    """TC-T72-EP-002 [EP/正常输入] GET /api/datasets/{key}/download 支持全量 200 与 Range 断点续传 206 Partial Content。"""
    client: TestClient = env["client"]
    full = client.get("/api/datasets/etth1/download")
    assert full.status_code == 200
    assert full.content == CSV_PAYLOAD
    assert "ETTh1.csv" in full.headers["content-disposition"]

    part = client.get("/api/datasets/etth1/download", headers={"Range": "bytes=0-15"})
    assert part.status_code == 206
    assert part.content == CSV_PAYLOAD[:16]
    assert part.headers["content-range"].startswith("bytes 0-15/")


def test_tc_t72_ep_003_lab_standalone_homepage_uses_unified_theme_zero_cdn(env: dict[str, Any]) -> None:
    """TC-T72-EP-003 [EP/正常输入] lab_app 独立首页 GET / 复用浅黑青灰样式、展示实时数据集与接口模板且 100% 离线零 CDN。"""
    resp = env["client"].get("/")
    assert resp.status_code == 200
    html = resp.text
    assert 'data-theme="ts-mirror"' in html
    assert "/static/css/ts-mirror.css" in html
    assert not re.search(r'<(?:script|link)[^>]+(?:src|href)="https?://', html, re.IGNORECASE)
    assert "ETTh1" in html
    assert "/docs" in html
    assert env["client"].get("/static/css/ts-mirror.css").status_code == 200


# ---------------------------------------------------------------------------
# 2. [信息缺失] EP：不存在 key 返 404、缺 target_dir 返 422 且绝不建空文件
# ---------------------------------------------------------------------------


def test_tc_t72_ep_004_missing_key_or_target_dir_returns_404_422_no_file_created(env: dict[str, Any]) -> None:
    """TC-T72-EP-004 [EP/信息缺失] 拉取不存在数据集返 404，缺失/空白 target_dir 返 422，零文件创建。"""
    r_404 = env["client"].post("/api/datasets/unknown_ds/pull", json={"target_dir": str(env["out_dir"])})
    assert r_404.status_code == 404
    assert r_404.headers["content-type"].startswith("application/problem+json")

    r_422 = env["client"].post("/api/datasets/etth1/pull", json={"target_dir": "   "})
    assert r_422.status_code == 422
    assert not env["out_dir"].exists()


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：校验和篡改 502 清残片；同名异内容文件 409；未下载项 409
# ---------------------------------------------------------------------------


def test_tc_t72_dt_001_tampered_sha256_or_size_deletes_part_and_returns_502(env: dict[str, Any]) -> None:
    """TC-T72-DT-001 [DT/信息矛盾] 远端返回被篡改字节导致 SHA256/体积与清单矛盾→彻底删除 .part 返 RFC 9457 502。"""
    env["storage"].entity_bytes = b"tampered-corrupted-content-different-hash-and-size"
    out_dir: Path = env["out_dir"]

    resp = env["client"].post("/api/datasets/etth1/pull", json={"target_dir": str(out_dir), "verify_sha256": True})
    assert resp.status_code == 502
    assert resp.headers["content-type"].startswith("application/problem+json")
    assert not (out_dir / "ETTh1.csv").exists()
    assert not (out_dir / "ETTh1.csv.part").exists()


def test_tc_t72_dt_002_existing_different_local_file_conflict_returns_409_unless_overwrite(env: dict[str, Any]) -> None:
    """TC-T72-DT-002 [DT/信息矛盾] 目标目录已存在不同内容的同名文件且 overwrite=False 时返 409 冲突保护原文件；overwrite=True 允许覆盖。"""
    out_dir: Path = env["out_dir"]
    out_dir.mkdir(parents=True, exist_ok=True)
    existing = out_dir / "ETTh1.csv"
    existing.write_bytes(b"user-modified-local-copy")

    r_409 = env["client"].post("/api/datasets/etth1/pull", json={"target_dir": str(out_dir), "overwrite": False})
    assert r_409.status_code == 409
    assert existing.read_bytes() == b"user-modified-local-copy"

    r_ok = env["client"].post("/api/datasets/etth1/pull", json={"target_dir": str(out_dir), "overwrite": True})
    assert r_ok.status_code == 200
    assert existing.read_bytes() == CSV_PAYLOAD


def test_tc_t72_dt_003_pull_pending_not_downloaded_dataset_returns_409(env: dict[str, Any]) -> None:
    """TC-T72-DT-003 [DT/信息矛盾] 拉取尚处于 pending 状态的数据集返回 409 拒绝拉取。"""
    resp = env["client"].post("/api/datasets/pending_one/pull", json={"target_dir": str(env["out_dir"])})
    assert resp.status_code == 409


# ---------------------------------------------------------------------------
# 4. [异常输出] EG 错误推测：OpenList 返回 HTML 报错页被拦截清理 .part 返 502
# ---------------------------------------------------------------------------


def test_tc_t72_eg_001_html_error_page_from_openlist_intercepted_and_cleaned(env: dict[str, Any]) -> None:
    """TC-T72-EG-001 [EG/异常输出] OpenList 流式返回 HTML 报错页（哪怕关闭 sha256）仍被 100% 拦截清理 .part 返 502。"""
    env["storage"].entity_bytes = b"<!DOCTYPE html><html><body>502 Bad Gateway</body></html>"
    out_dir: Path = env["out_dir"]

    resp = env["client"].post("/api/datasets/etth1/pull", json={"target_dir": str(out_dir), "verify_sha256": False})
    assert resp.status_code == 502
    assert resp.headers["content-type"].startswith("application/problem+json")
    assert not (out_dir / "ETTh1.csv").exists()
    assert not (out_dir / "ETTh1.csv.part").exists()


# ---------------------------------------------------------------------------
# 5. [服务超时] ST 状态转换：模拟范围：FakeOpenList 模拟流读取中途抛 ReadTimeout
# ---------------------------------------------------------------------------


def test_tc_t72_st_001_stream_timeout_retries_3x_and_cleans_part_returning_504(env: dict[str, Any]) -> None:
    """TC-T72-ST-001 [ST/服务超时] 模拟范围：FakeOpenList 连续 3 次流超时→重试 3 次后彻底清除 .part 残片并返 504。"""
    env["storage"].entity_always_timeout = True
    out_dir: Path = env["out_dir"]

    resp = env["client"].post("/api/datasets/etth1/pull", json={"target_dir": str(out_dir)})
    assert resp.status_code == 504
    assert env["storage"].entity_download_calls == 3
    assert not (out_dir / "ETTh1.csv").exists()
    assert not (out_dir / "ETTh1.csv.part").exists()


def test_tc_t72_st_002_transient_stream_timeout_recovers_on_third_attempt(env: dict[str, Any]) -> None:
    """TC-T72-ST-002 [ST/服务超时] 模拟范围：FakeOpenList 前2次抛 ReadTimeout、第3次成功→原子落盘校验通过。"""
    env["storage"].entity_fail_sequence = [httpx.ReadTimeout("t1"), httpx.ReadTimeout("t2")]
    out_dir: Path = env["out_dir"]

    resp = env["client"].post("/api/datasets/etth1/pull", json={"target_dir": str(out_dir)})
    assert resp.status_code == 200
    assert env["storage"].entity_download_calls == 3
    assert (out_dir / "ETTh1.csv").read_bytes() == CSV_PAYLOAD
    assert not (out_dir / "ETTh1.csv.part").exists()
