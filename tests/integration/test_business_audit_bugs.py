"""深度业务链路审计测试（专抓「有单测但仍漏过」的 8 个真实跨层/跨页业务 Bug · ISO/IEC/IEEE 29119-3 / 29119-4）。

设计原则：不满足于 Mock 单个函数，直接沿真实用户点击与 HTTP 契约端到端验证每条业务闭环。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, TypeVar

import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel
from sqlmodel import Session, select

from lab_app.main import create_lab_app
from pc_app.db import BatchJob, Dataset, FailureLog, BatchItem, create_db_engine, init_db
from pc_app.main import create_pc_app
from shared.config import ProxyConfig
from shared.openlist_client import RemoteFileMeta, StorageAdapter
from shared.schemas import CatalogJson, DatasetDTO

T = TypeVar("T", bound=BaseModel)
PROXY = ProxyConfig(scheme="http", host="127.0.0.1", port=7897, enabled=True)


class _MemStorage(StorageAdapter):
    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}

    def authenticate(self) -> str:
        return "tok"

    def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> RemoteFileMeta:
        data = local_path.read_bytes()
        self.files[remote_path] = data
        return RemoteFileMeta(name=local_path.name, path=remote_path, size=len(data), is_dir=False)

    def get_meta(self, remote_path: str) -> RemoteFileMeta:
        data = self.files[remote_path]
        return RemoteFileMeta(name=Path(remote_path).name, path=remote_path, size=len(data), is_dir=False)

    def list_dir(self, remote_dir: str) -> list[RemoteFileMeta]:
        return []

    def download_to(self, remote_path: str, local_dest: Path) -> Path:
        local_dest.parent.mkdir(parents=True, exist_ok=True)
        local_dest.write_bytes(self.files[remote_path])
        return local_dest

    def remove_path(self, remote_dir: str, names: list[str]) -> None:
        pass


class _StubAI:
    def create(self, *, response_model: type[T], messages: list[dict[str, str]], **_: Any) -> T:
        import json

        payload = json.loads(messages[-1]["content"])
        tasks = [
            {
                "dataset_id": d["dataset_id"],
                "slug": d["slug"],
                "branch_type": "direct_download",
                "source_url": d["access_url"],
                "download_tool": "httpx",
                "expected_extensions": [".csv"],
                "target_mirror_dir": f"/ts_dataset_mirror/datasets/{d['slug']}/",
                "plan_rationale": "audit",
            }
            for d in payload["datasets"]
        ]
        return response_model.model_validate({"batch_id": payload["batch_id"], "tasks": tasks})


@pytest.fixture
def audit_env(tmp_path: Path):
    ws = tmp_path / "ws"
    engine = create_db_engine(f"sqlite:///{tmp_path / 'audit.db'}")
    init_db(engine)
    storage = _MemStorage()
    ai = _StubAI()
    app = create_pc_app(
        engine=engine,
        workspace_dir=ws,
        storage=storage,
        ai_client=ai,
        proxy_cfg=PROXY,
        retry_wait_seconds=0.0,
        enable_scheduler=False,
    )
    client = TestClient(app)
    yield {"ws": ws, "engine": engine, "storage": storage, "app": app, "client": client}
    engine.dispose()


# ---------------------------------------------------------------------------
# BUG-1：点击「重下」必须真正创建并排队执行单点批次（而不只是把 status 改成 pending）
# ---------------------------------------------------------------------------


def test_audit_bug1_redownload_actually_schedules_batch_when_staging_empty(
    audit_env: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """AUDIT-BUG-001: POST /api/datasets/{id}/redownload 在暂存为空且有链接时必须真正调度批次并返回 batch_id。"""
    scheduled: list[tuple[str, list[int]]] = []

    def _fake_bg(engine: Any, batch_id: str, ds_ids: list[int], *_a: Any, **_kw: Any) -> None:
        scheduled.append((batch_id, list(ds_ids)))

    import pc_app.routes.batches as batches_mod

    monkeypatch.setattr(batches_mod, "_run_batch_background", _fake_bg)

    with Session(audit_env["engine"]) as session:
        ds = Dataset(
            slug="elec", name="Electricity", normalized_name="electricity",
            acquisition_type="direct_download", access_url="https://example.org/elec.zip",
            access_method="direct", status="failed",
        )
        session.add(ds)
        session.flush()
        assert ds.dataset_id is not None
        job = BatchJob(batch_id="old_b", thread_id="lg_old_b", target_size=1, status="completed", staging_cleared=True)
        session.add(job)
        session.flush()
        it = BatchItem(batch_id="old_b", dataset_id=ds.dataset_id, branch_type="direct_download", retry_count=3)
        session.add(it)
        session.flush()
        assert it.item_id is not None
        session.add(FailureLog(dataset_id=ds.dataset_id, item_id=it.item_id, dataset_name="Electricity", error_reason="err", resolved=False))
        session.commit()
        ds_id = ds.dataset_id

    resp = audit_env["client"].post(f"/api/datasets/{ds_id}/redownload")
    assert resp.status_code == 202
    body = resp.json()
    assert body.get("batch_id"), "重下接口未创建真实执行批次（batch_id 缺失）"
    assert scheduled == [(body["batch_id"], [ds_id])]


# ---------------------------------------------------------------------------
# BUG-2：详情页编辑弹窗必须支持修改 access_url 与 acquisition_type
# ---------------------------------------------------------------------------


def test_audit_bug2_detail_edit_modal_exposes_access_url_and_acquisition_type(audit_env: dict[str, Any]) -> None:
    """AUDIT-BUG-002: 详情页编辑弹窗必须包含 access_url 与 acquisition_type 表单项，否则缺链/错链条目在网页端无法修复。"""
    with Session(audit_env["engine"]) as session:
        session.add(
            Dataset(
                slug="missing_link", name="MissingLink", normalized_name="missinglink",
                acquisition_type="manual_or_unknown", access_url="", access_method="论文未给链", status="pending",
            )
        )
        session.commit()

    html = audit_env["client"].get("/datasets/missing_link").text
    assert 'name="access_url"' in html
    assert 'name="acquisition_type"' in html


# ---------------------------------------------------------------------------
# BUG-3：from-url 勾选 run_immediately=True 必须真正调度后台下载（绝非 lambda: None）
# ---------------------------------------------------------------------------


def test_audit_bug3_from_url_run_immediately_schedules_real_batch_api_and_ui(
    audit_env: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """AUDIT-BUG-003: /api/datasets/from-url 与 /partials/intake/from-url 开启 run_immediately 时必须真正触发单点批次。"""
    scheduled: list[tuple[str, list[int]]] = []

    def _fake_bg(engine: Any, batch_id: str, ds_ids: list[int], *_a: Any, **_kw: Any) -> None:
        scheduled.append((batch_id, list(ds_ids)))

    import pc_app.routes.batches as batches_mod

    monkeypatch.setattr(batches_mod, "_run_batch_background", _fake_bg)

    r_api = audit_env["client"].post(
        "/api/datasets/from-url",
        json={
            "name": "InstantAPI",
            "source_url": "https://files.example.org/instant.csv",
            "acquisition_type": "direct_download",
            "run_immediately": True,
        },
    )
    assert r_api.status_code == 202
    assert r_api.json().get("batch_id"), "from-url run_immediately=True 未真正创建批次"
    assert len(scheduled) == 1

    # 清除该 planning 批次后再测网页表单通道
    with Session(audit_env["engine"]) as session:
        for job in session.exec(select(BatchJob)).all():
            session.delete(job)
        session.commit()

    r_ui = audit_env["client"].post(
        "/partials/intake/from-url",
        data={
            "name": "InstantUI",
            "source_url": "https://files.example.org/instant_ui.csv",
            "acquisition_type": "direct_download",
            "run_immediately": "true",
        },
    )
    assert r_ui.status_code == 200
    assert len(scheduled) == 2


# ---------------------------------------------------------------------------
# BUG-4：存在 planning/running 批次时禁止并发再触发第二个批次（防双跑竞态）
# ---------------------------------------------------------------------------


def test_audit_bug4_trigger_batch_rejects_concurrent_active_batch_with_409(audit_env: dict[str, Any]) -> None:
    """AUDIT-BUG-004: 当已有 status='running' 或 'planning' 的批次在执行中，即便暂存目录尚为空也必须返回 409 拒绝并发双跑。"""
    with Session(audit_env["engine"]) as session:
        ds = Dataset(
            slug="s1", name="S1", normalized_name="s1",
            acquisition_type="direct_download", access_url="https://files.example.org/s1.csv",
            access_method="direct", status="pending",
        )
        session.add(ds)
        session.add(BatchJob(batch_id="active_b", thread_id="lg_active_b", target_size=1, status="running"))
        session.commit()
        session.refresh(ds)
        ds_id = ds.dataset_id

    resp = audit_env["client"].post("/api/batches/trigger", json={"dataset_ids": [ds_id]})
    assert resp.status_code == 409
    assert resp.headers["content-type"].startswith("application/problem+json")


# ---------------------------------------------------------------------------
# BUG-5：实验室流式下载严禁一次性 read_bytes() 爆内存（验证大文件/Range 分块流式返回）
# ---------------------------------------------------------------------------


def test_audit_bug5_lab_download_streams_without_calling_read_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AUDIT-BUG-005: lab_app GET /api/datasets/{key}/download 必须分块流式输出，绝不可调用 Path.read_bytes() 一次性吃光内存。"""
    storage = _MemStorage()
    payload = b"0123456789ABCDEF" * 1024  # 16 KB
    import hashlib

    sha = hashlib.sha256(payload).hexdigest()
    f_path = tmp_path / "big.csv"
    f_path.write_bytes(payload)
    storage.upload_file(f_path, "/ts_dataset_mirror/datasets/big/big.csv")

    cat = CatalogJson(
        generated_at="2026-12-31T00:00:00Z",
        total_datasets=1,
        downloaded_count=1,
        datasets=[
            DatasetDTO(
                dataset_id=1, slug="big", name="BigTS", normalized_name="bigts",
                acquisition_type="direct_download", access_url="https://x.org/big.csv",
                access_method="direct", status="downloaded",
                mirror_path="/ts_dataset_mirror/datasets/big/big.csv",
                file_size=len(payload), sha256=sha,
            )
        ],
    )
    cat_file = tmp_path / "catalog.json"
    cat_file.write_text(cat.model_dump_json(), encoding="utf-8")
    storage.upload_file(cat_file, "/ts_dataset_mirror/catalog.json")

    app = create_lab_app(storage=storage, cache_dir=tmp_path / "lab_cache", retry_wait_seconds=0.0)
    client = TestClient(app)

    orig_read_bytes = Path.read_bytes

    def _forbid_big_read_bytes(self: Path) -> bytes:
        if self.name == "big.csv":
            raise AssertionError("禁止对下载数据文件调用 Path.read_bytes() 一次性加载全量进内存！")
        return orig_read_bytes(self)

    monkeypatch.setattr(Path, "read_bytes", _forbid_big_read_bytes)

    r_full = client.get("/api/datasets/big/download")
    assert r_full.status_code == 200
    assert r_full.content == payload

    r_range = client.get("/api/datasets/big/download", headers={"Range": "bytes=10-25"})
    assert r_range.status_code == 206
    assert r_range.content == payload[10:26]
    assert r_range.headers["content-range"] == f"bytes 10-25/{len(payload)}"


# ---------------------------------------------------------------------------
# BUG-6 & BUG-7：UI 静默按钮反馈、旧 5 份文案清理、补全结果实时写入日志、PUT 一致性校验
# ---------------------------------------------------------------------------


def test_audit_bug6_ui_feedback_and_no_stale_5_item_copy(audit_env: dict[str, Any]) -> None:
    """AUDIT-BUG-006: /intake 无残留 /5 旧文案、.bib 导入有回调反馈；/settings 检空按钮有 toast 反馈；/pipeline 补全提示展示真实计数。"""
    intake_html = audit_env["client"].get("/intake").text
    assert "/ 5" not in intake_html
    assert "满 5 份" not in intake_html
    assert 'hx-swap="none"' not in intake_html

    settings_html = audit_env["client"].get("/settings").text
    assert 'hx-swap="none"' not in settings_html

    pipeline_html = audit_env["client"].get("/pipeline").text
    assert "d.enriched" in pipeline_html or "d.scanned" in pipeline_html


def test_audit_bug8_update_dataset_rejects_direct_download_with_blank_url(audit_env: dict[str, Any]) -> None:
    """AUDIT-BUG-008: PUT /api/datasets/{id} 将 direct_download 的 access_url 改为空串时必须返回 422 拒绝。"""
    with Session(audit_env["engine"]) as session:
        ds = Dataset(
            slug="has_url", name="HasUrl", normalized_name="hasurl",
            acquisition_type="direct_download", access_url="https://files.example.org/a.csv",
            access_method="direct", status="pending",
        )
        session.add(ds)
        session.commit()
        session.refresh(ds)
        ds_id = ds.dataset_id

    resp = audit_env["client"].put(f"/api/datasets/{ds_id}", json={"access_url": "   "})
    assert resp.status_code == 422
    assert resp.headers["content-type"].startswith("application/problem+json")
