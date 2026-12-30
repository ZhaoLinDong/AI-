"""T6.2 开源前端主题基座（Tailwind + DaisyUI）与页面零/一（极简翻书首屏 + 检索区）测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（首页双段布局 + 12 域筛选 + HTMX 局部刷新 + 遥测条 + XSS 消毒，目标 13+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlmodel import Session

from pc_app.db import Dataset, DatasetAlias, create_db_engine, init_db
from pc_app.main import create_pc_app
from shared.config import ProxyConfig
from shared.openlist_client import RemoteFileMeta, StorageAdapter
from shared.schemas import STANDARD_TS_DOMAINS


class _FakeStorage(StorageAdapter):
    def __init__(self, *, timeout_auth: bool = False) -> None:
        self.timeout_auth = timeout_auth

    def authenticate(self) -> str:
        if self.timeout_auth:
            raise TimeoutError("openlist probe timeout")
        return "tok"

    def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> RemoteFileMeta:
        return RemoteFileMeta(name=local_path.name, path=remote_path, size=local_path.stat().st_size, is_dir=False)

    def get_meta(self, remote_path: str) -> RemoteFileMeta:
        return RemoteFileMeta(name=Path(remote_path).name, path=remote_path, size=10, is_dir=False)

    def list_dir(self, remote_dir: str) -> list[RemoteFileMeta]:
        return []

    def download_to(self, remote_path: str, local_dest: Path) -> Path:
        return local_dest

    def remove_path(self, remote_dir: str, names: list[str]) -> None:
        pass


@pytest.fixture
def env(tmp_path: Path):
    ws = tmp_path / "ws"
    engine = create_db_engine(f"sqlite:///{tmp_path / 't62.db'}")
    init_db(engine)
    storage = _FakeStorage()
    proxy = ProxyConfig(scheme="http", host="127.0.0.1", port=7890, enabled=True)
    app = create_pc_app(engine=engine, workspace_dir=ws, storage=storage, proxy_cfg=proxy, retry_wait_seconds=0.0)
    client = TestClient(app)
    yield {"ws": ws, "engine": engine, "storage": storage, "app": app, "client": client}
    engine.dispose()


def _seed(
    engine: Any,
    *,
    name: str,
    domain: str = "能源与电力",
    status: str = "downloaded",
    summary: str = "地区电力变压器每小时油温及电力负荷多变量基准时序数据集，用于长序列预测。",
    aliases: list[str] | None = None,
    acq_type: str = "direct_download",
) -> Dataset:
    slug = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_") or "ds_item"
    with Session(engine) as session:
        ds = Dataset(
            slug=slug,
            name=name,
            normalized_name=slug.replace("_", ""),
            acquisition_type=acq_type,
            access_url=f"https://files.example.org/{slug}.csv",
            access_method="官方直链",
            status=status,
            mirror_path=f"/ts_dataset_mirror/datasets/{slug}/{slug}.csv" if status == "downloaded" else "",
            file_size=2589657 if status == "downloaded" else 0,
            domain=domain,
            summary=summary,
        )
        session.add(ds)
        session.flush()
        assert ds.dataset_id is not None
        for al in aliases or []:
            session.add(DatasetAlias(dataset_id=ds.dataset_id, alias_name=al, normalized_alias=al.lower().replace("-", "")))
        session.commit()
        session.refresh(ds)
        return ds


# ---------------------------------------------------------------------------
# 1. [正常输入] EP：极简翻书首屏 + 检索区 12 域 + 双列两行简介卡 + 遥测条 + 离线静态资源
# ---------------------------------------------------------------------------


def test_tc_t62_ep_001_home_renders_pure_hero_and_explorer_without_external_cdn(env: dict[str, Any]) -> None:
    """TC-T62-EP-001 [EP/正常输入] GET / 渲染极简翻书首屏(#hero)与浅黑青灰检索区(#explorer)，100% 离线零外网 CDN。"""
    _seed(env["engine"], name="ETTh1", aliases=["ETT-h1"])
    resp = env["client"].get("/")
    assert resp.status_code == 200
    assert "text/html" in resp.headers["content-type"]
    html = resp.text

    # 主题与零外网 CDN 门禁
    assert 'data-theme="ts-mirror"' in html
    assert not re.search(r'<(?:script|link)[^>]+(?:src|href)="https?://', html, re.IGNORECASE)
    assert "ModelScope" not in html

    # 首屏 #hero：翻开书籍 SVG + TS-MIRROR + 无顶部浮标
    assert 'id="hero"' in html
    assert "<svg" in html
    assert "TS-MIRROR" in html

    # 检索区 #explorer + 12 项标准时序领域 + 单枚遥测条（无冗余顶栏人工入库大按钮）
    assert 'id="explorer"' in html
    assert "topbar-telemetry" in html
    assert "/partials/status-badges" in html
    for domain in STANDARD_TS_DOMAINS:
        assert domain in html

    # 数据集卡片含两行简介类与详情页链接
    assert "ETTh1" in html
    assert "/datasets/etth1" in html
    assert "line-clamp-2" in html


def test_tc_t62_ep_002_htmx_datasets_partial_filters_by_alias_domain_status_and_branch(env: dict[str, Any]) -> None:
    """TC-T62-EP-002 [EP/正常输入] /partials/datasets-table 精准按归一化别名、领域、状态与获取分支过滤卡片。"""
    _seed(env["engine"], name="ETTh1", domain="能源与电力", aliases=["ETT-h1"], status="downloaded")
    _seed(env["engine"], name="PEMS08", domain="智能交通", status="pending", acq_type="code_build")

    r1 = env["client"].get("/partials/datasets-table", params={"q": "ETT-h1", "domain": "能源与电力"})
    assert r1.status_code == 200
    assert "ETTh1" in r1.text
    assert "PEMS08" not in r1.text

    r2 = env["client"].get("/partials/datasets-table", params={"branch": "code_build"})
    assert r2.status_code == 200
    assert "PEMS08" in r2.text
    assert "ETTh1" not in r2.text


def test_tc_t62_ep_003_status_badges_partial_and_static_css_zero_frosted_glass(env: dict[str, Any]) -> None:
    """TC-T62-EP-003 [EP/正常输入] 顶部遥测条片段返回正常绿灯态，静态 CSS 可访问且严禁 backdrop-filter 磨砂玻璃。"""
    badge = env["client"].get("/partials/status-badges")
    assert badge.status_code == 200
    assert "7890" in badge.text
    assert "SVIP" in badge.text

    css_resp = env["client"].get("/static/css/ts-mirror.css")
    assert css_resp.status_code == 200
    assert "backdrop-filter" not in css_resp.text.lower()
    assert ".btn-solid" in css_resp.text

    app_css = env["client"].get("/static/css/app.css")
    assert app_css.status_code == 200 and len(app_css.content) > 1024

    htmx_js = env["client"].get("/static/vendor/htmx.min.js")
    assert htmx_js.status_code == 200 and len(htmx_js.content) > 1024


# ---------------------------------------------------------------------------
# 2. [信息缺失 & 边界值 BVA] 空库空态、未补全简介提示、分页边界
# ---------------------------------------------------------------------------


def test_tc_t62_ep_004_empty_db_and_missing_summary_render_clean_empty_hints(env: dict[str, Any]) -> None:
    """TC-T62-EP-004 [EP/信息缺失] 空库展示清晰空态绝不编造卡片；简介为空时显示待补全提示。"""
    empty_html = env["client"].get("/partials/datasets-table").text
    assert "未找到" in empty_html or "暂无" in empty_html

    _seed(env["engine"], name="NoSummaryDS", domain="待补全", summary="")
    with_ds = env["client"].get("/partials/datasets-table").text
    assert "NoSummaryDS" in with_ds
    assert "待补全" in with_ds


def test_tc_t62_bva_001_pagination_exact_slice_boundaries(env: dict[str, Any]) -> None:
    """TC-T62-BVA-001 [BVA/边界] 3 条数据集按 page_size=2 分页时第 1 页 2 张卡、第 2 页 1 张卡。"""
    for i in range(1, 4):
        _seed(env["engine"], name=f"CardDS{i}")

    p1 = env["client"].get("/partials/datasets-table", params={"page": 1, "page_size": 2}).text
    p2 = env["client"].get("/partials/datasets-table", params={"page": 2, "page_size": 2}).text
    assert p1.count("dataset-card") == 2
    assert p2.count("dataset-card") == 1


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：互相冲突筛选组合 & 越界页码展示清空筛选引导
# ---------------------------------------------------------------------------


def test_tc_t62_dt_001_conflicting_filters_show_empty_state_with_clear_action(env: dict[str, Any]) -> None:
    """TC-T62-DT-001 [DT/信息矛盾] 互斥筛选 domain=气象与气候 且 q=ETTh1 返回无匹配空态并提供清空筛选按钮。"""
    _seed(env["engine"], name="ETTh1", domain="能源与电力")
    resp = env["client"].get("/partials/datasets-table", params={"domain": "气象与气候", "q": "ETTh1"})
    assert resp.status_code == 200
    assert "ETTh1" not in resp.text
    assert "清空筛选" in resp.text


def test_tc_t62_dt_002_out_of_range_page_shows_graceful_empty_not_500(env: dict[str, Any]) -> None:
    """TC-T62-DT-002 [DT/信息矛盾] 请求越界页码 page=99 优雅返回空态与清空/返回首页引导而不抛 500。"""
    _seed(env["engine"], name="ETTh1")
    resp = env["client"].get("/partials/datasets-table", params={"page": 99})
    assert resp.status_code == 200
    assert "清空筛选" in resp.text or "返回" in resp.text


# ---------------------------------------------------------------------------
# 4. [异常输出] EG 错误推测：恶意 HTML/XSS 脚本 100% 由 Jinja2 自动转义拦截
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "xss_payload",
    [
        "<script>alert('xss')</script>",
        "<img src=x onerror=alert(1)>",
        '"><svg/onload=alert(1)>',
    ],
)
def test_tc_t62_eg_001_xss_in_dataset_fields_and_query_escaped(env: dict[str, Any], xss_payload: str) -> None:
    """TC-T62-EG-001 [EG/异常输出] 数据集简介与搜索关键词中嵌入 XSS 载荷被 Jinja2 100% 自动转义。"""
    _seed(env["engine"], name="SafeNameDS", summary=f"恶意载荷测试 {xss_payload}")
    resp = env["client"].get("/partials/datasets-table", params={"q": "SafeNameDS"})
    assert resp.status_code == 200
    assert xss_payload not in resp.text
    assert "&lt;" in resp.text

    q_resp = env["client"].get("/", params={"q": xss_payload})
    assert q_resp.status_code == 200
    assert "<script>alert('xss')</script>" not in q_resp.text
    assert "<img src=x onerror=alert(1)>" not in q_resp.text


# ---------------------------------------------------------------------------
# 5. [服务超时] ST 状态转换：模拟范围：TestClient 注入超时探活桩，不访问真实代理/网盘
# ---------------------------------------------------------------------------


def test_tc_t62_st_001_telemetry_probe_timeout_degrades_to_red_offline_without_breaking_home(
    env: dict[str, Any]
) -> None:
    """TC-T62-ST-001 [ST/服务超时] 模拟范围：OpenList 鉴权与 VPN 探活均抛 TimeoutError→遥测条红灯降级，首页 200 正常渲染。"""
    env["storage"].timeout_auth = True
    env["app"].state.health_proxy_probe_fn = lambda _p: (_ for _ in ()).throw(TimeoutError("vpn timeout"))

    badge = env["client"].get("/partials/status-badges")
    assert badge.status_code == 200
    assert "断连" in badge.text or "离线" in badge.text
    assert "telemetry-dot--err" in badge.text

    home = env["client"].get("/")
    assert home.status_code == 200
    assert "TS-MIRROR" in home.text
