"""T6.3 页面二：数据集详情独立全页（/datasets/{slug} · 三层 Sticky + 4 子 Tab + 删除弹窗）测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（详情全页 + 4 子 Tab + Markdown 安全渲染 + 网盘目录超时回退，目标 12+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlmodel import Session

from pc_app.db import (
    BatchItem,
    BatchJob,
    Dataset,
    DatasetAlias,
    FailureLog,
    Paper,
    PaperDataset,
    SyncCursor,
    create_db_engine,
    init_db,
)
from pc_app.main import create_pc_app
from shared.openlist_client import RemoteFileMeta, StorageAdapter, StorageError


class _FakeStorage(StorageAdapter):
    def __init__(self, *, timeout_list: bool = False) -> None:
        self.timeout_list = timeout_list
        self.remote_items: list[RemoteFileMeta] = [
            RemoteFileMeta(name="ETTh1.csv", path="/ts_dataset_mirror/datasets/etth1/ETTh1.csv", size=2589657, is_dir=False)
        ]

    def authenticate(self) -> str:
        return "tok"

    def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> RemoteFileMeta:
        return RemoteFileMeta(name=local_path.name, path=remote_path, size=local_path.stat().st_size, is_dir=False)

    def get_meta(self, remote_path: str) -> RemoteFileMeta:
        return RemoteFileMeta(name=Path(remote_path).name, path=remote_path, size=2589657, is_dir=False)

    def list_dir(self, remote_dir: str) -> list[RemoteFileMeta]:
        if self.timeout_list:
            raise TimeoutError("openlist list_dir timeout")
        return list(self.remote_items)

    def download_to(self, remote_path: str, local_dest: Path) -> Path:
        return local_dest

    def remove_path(self, remote_dir: str, names: list[str]) -> None:
        pass


@pytest.fixture
def env(tmp_path: Path):
    ws = tmp_path / "ws"
    engine = create_db_engine(f"sqlite:///{tmp_path / 't63.db'}")
    init_db(engine)
    storage = _FakeStorage()
    app = create_pc_app(engine=engine, workspace_dir=ws, storage=storage, retry_wait_seconds=0.0)
    client = TestClient(app)
    yield {"ws": ws, "engine": engine, "storage": storage, "app": app, "client": client}
    engine.dispose()


def _seed_rich_dataset(engine: Any, *, slug: str = "etth1", name: str = "ETTh1", summary: str = "## 电力负荷简介\n\n采集每小时**变压器油温**序列。") -> Dataset:
    with Session(engine) as session:
        ds = Dataset(
            slug=slug,
            name=name,
            normalized_name=slug.replace("_", ""),
            acquisition_type="direct_download",
            access_url="https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETTh1.csv",
            access_method="GitHub 官方直链 CSV",
            status="downloaded",
            mirror_path=f"/ts_dataset_mirror/datasets/{slug}/ETTh1.csv",
            file_size=2589657,
            sha256="a" * 64,
            domain="能源与电力",
            summary=summary,
        )
        session.add(ds)
        session.flush()
        assert ds.dataset_id is not None
        session.add(DatasetAlias(dataset_id=ds.dataset_id, alias_name="ETT-h1", normalized_alias="etth1"))
        if session.get(SyncCursor, "openalex_aaai") is None:
            session.add(SyncCursor(source_key="openalex_aaai", source_name="AAAI", source_type="api"))
            session.flush()
        session.add(
            Paper(
                paper_id="paper_informer",
                source_key="openalex_aaai",
                title="Informer: Beyond Efficient Transformer for Long Sequence Time-Series Forecasting",
                normalized_title="informerbeyondefficienttransformer",
                venue="AAAI",
                year=2021,
            )
        )
        session.flush()
        session.add(
            PaperDataset(
                paper_id="paper_informer",
                dataset_id=ds.dataset_id,
                evidence="We collect ETT (Electricity Transformer Temperature) datasets.",
            )
        )
        job = BatchJob(batch_id="batch_d1", thread_id="lg_d1", target_size=1, status="completed", staging_cleared=True)
        session.add(job)
        session.flush()
        item = BatchItem(batch_id="batch_d1", dataset_id=ds.dataset_id, branch_type="direct_download", checkpoint_ok=True, retry_count=0)
        session.add(item)
        session.commit()
        session.refresh(ds)
        return ds


# ---------------------------------------------------------------------------
# 1. [正常输入] EP：全页 8 字段 + Markdown + 别名 + 论文溯源 + 4 子 Tab + 编辑弹窗保存
# ---------------------------------------------------------------------------


def test_tc_t63_ep_001_detail_page_renders_8_fields_markdown_aliases_papers_and_modals(env: dict[str, Any]) -> None:
    """TC-T63-EP-001 [EP/正常输入] GET /datasets/{slug} 返回 200 并完整渲染三层 Sticky、Markdown、别名、论文溯源与确认弹窗。"""
    _seed_rich_dataset(env["engine"])
    resp = env["client"].get("/datasets/etth1")
    assert resp.status_code == 200
    html = resp.text

    assert "ETTh1" in html
    assert "能源与电力" in html
    assert "ETT-h1" in html
    assert "Informer" in html
    assert "/ts_dataset_mirror/datasets/etth1/ETTh1.csv" in html
    assert "<strong>变压器油温</strong>" in html
    assert "detail-sticky-compact" in html
    assert "detail-sticky-tabs" in html
    assert "<dialog" in html


@pytest.mark.parametrize(
    ("tab_name", "expected_marker"),
    [
        ("intro", "变压器油温"),
        ("files", "ETTh1.csv"),
        ("logs", "batch_d1"),
        ("lab_code", "127.0.0.1:8100/api/datasets/etth1/pull"),
    ],
)
def test_tc_t63_ep_002_all_four_sub_tabs_render_expected_partials(
    env: dict[str, Any], tab_name: str, expected_marker: str
) -> None:
    """TC-T63-EP-002 [EP/正常输入] intro/files/logs/lab_code 四个子 Tab 局部路由均返回 200 及准确内容。"""
    _seed_rich_dataset(env["engine"])
    resp = env["client"].get(f"/partials/datasets/etth1/tab/{tab_name}")
    assert resp.status_code == 200
    assert expected_marker in resp.text


def test_tc_t63_ep_003_edit_from_detail_persists_and_reloads_cleanly(env: dict[str, Any]) -> None:
    """TC-T63-EP-003 [EP/正常输入] 在详情页提交编辑更新简介与领域后持久落库，刷新详情页立即呈现新内容。"""
    ds = _seed_rich_dataset(env["engine"])
    put = env["client"].put(
        f"/api/datasets/{ds.dataset_id}",
        json={"domain": "工业与设备", "summary": "更新后的工业变压器多变量监测时间序列基准数据集说明文字。"},
    )
    assert put.status_code == 200
    page = env["client"].get("/datasets/etth1").text
    assert "工业与设备" in page
    assert "工业变压器多变量监测" in page


# ---------------------------------------------------------------------------
# 2. [信息缺失] EP：无简介、无关联论文、无构建日志均呈清晰空态不编造
# ---------------------------------------------------------------------------


def test_tc_t63_ep_004_missing_summary_papers_and_logs_show_clean_empty_states(env: dict[str, Any]) -> None:
    """TC-T63-EP-004 [EP/信息缺失] 简介/论文/构建日志全空时显示待补全与暂无记录空态，不编造假数据。"""
    with Session(env["engine"]) as session:
        session.add(
            Dataset(
                slug="bare_ts",
                name="BareTS",
                normalized_name="barets",
                acquisition_type="manual_or_unknown",
                access_method="人工登记",
                status="pending",
                domain="待补全",
                summary="",
            )
        )
        session.commit()

    page = env["client"].get("/datasets/bare_ts").text
    assert "待补全" in page
    assert "暂无" in page

    logs_html = env["client"].get("/partials/datasets/bare_ts/tab/logs").text
    assert "暂无" in logs_html


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：不存在 Slug 返回 404；编辑改名与已有别名冲突返 409 不覆盖
# ---------------------------------------------------------------------------


def test_tc_t63_dt_001_nonexistent_slug_returns_404(env: dict[str, Any]) -> None:
    """TC-T63-DT-001 [DT/信息矛盾] 访问不存在的数据集 Slug 返回 404 提示页与返回列表引导。"""
    resp = env["client"].get("/datasets/no_such_slug")
    assert resp.status_code == 404


def test_tc_t63_dt_002_edit_conflict_with_other_dataset_alias_rejected_409(env: dict[str, Any]) -> None:
    """TC-T63-DT-002 [DT/信息矛盾] 详情页编辑将名称改为其他数据集已占用的别名时返回 409 冲突且不覆盖。"""
    _seed_rich_dataset(env["engine"], slug="etth1", name="ETTh1")
    with Session(env["engine"]) as session:
        other = Dataset(
            slug="weather",
            name="Weather",
            normalized_name="weather",
            acquisition_type="direct_download",
            access_url="https://a.org/w.csv",
            access_method="direct",
            status="pending",
        )
        session.add(other)
        session.commit()
        session.refresh(other)
        other_id = other.dataset_id

    resp = env["client"].put(f"/api/datasets/{other_id}", json={"name": "ETT-h1"})
    assert resp.status_code == 409
    assert "Weather" in env["client"].get("/datasets/weather").text


# ---------------------------------------------------------------------------
# 4. [异常输出] EG 错误推测：非法子 Tab 返回 404；Markdown 含原始 <script>/<img> XSS 被消毒
# ---------------------------------------------------------------------------


def test_tc_t63_eg_001_unknown_tab_name_returns_404(env: dict[str, Any]) -> None:
    """TC-T63-EG-001 [EG/异常输出] 请求非法子 Tab 名 tab=unknown 被路由拦截返回 404。"""
    _seed_rich_dataset(env["engine"])
    resp = env["client"].get("/partials/datasets/etth1/tab/unknown")
    assert resp.status_code == 404


def test_tc_t63_eg_002_malicious_html_in_markdown_summary_sanitized(env: dict[str, Any]) -> None:
    """TC-T63-EG-002 [EG/异常输出] Markdown 简介中夹带 <script> 与 <img onerror> 时由 markdown-it-py 安全转义消毒。"""
    _seed_rich_dataset(
        env["engine"],
        slug="xss_md",
        name="XssMd",
        summary='正文安全内容 <script>alert("boom")</script> <img src=x onerror=alert(1)>',
    )
    resp = env["client"].get("/partials/datasets/xss_md/tab/intro")
    assert resp.status_code == 200
    assert '<script>alert("boom")</script>' not in resp.text
    assert "<img src=x onerror=alert(1)>" not in resp.text
    assert "&lt;script&gt;" in resp.text


# ---------------------------------------------------------------------------
# 5. [服务超时] ST 状态转换：模拟范围：TestClient + FakeStorageAdapter 模拟 list_dir 超时
# ---------------------------------------------------------------------------


def test_tc_t63_st_001_files_tab_storage_timeout_gracefully_degrades_with_retry(env: dict[str, Any]) -> None:
    """TC-T63-ST-001 [ST/服务超时] 模拟范围：FakeStorageAdapter list_dir 抛 TimeoutError→files 子 Tab 优雅展示超时重试且不阻塞主详情页。"""
    _seed_rich_dataset(env["engine"])
    env["storage"].timeout_list = True

    files_tab = env["client"].get("/partials/datasets/etth1/tab/files")
    assert files_tab.status_code == 200
    assert "超时" in files_tab.text
    assert "重试" in files_tab.text

    # 主详情页照常 200 渲染不受影响
    main_page = env["client"].get("/datasets/etth1")
    assert main_page.status_code == 200
    assert "ETTh1" in main_page.text
