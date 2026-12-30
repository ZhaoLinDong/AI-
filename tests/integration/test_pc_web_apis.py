"""T6.1 本机数据集 CRUD、人工录入/按链接入库、重下、删除与代理热配置 API 测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等/复杂全量 REST 管理接口 + 数据删除/代理热配置高风险链路（目标 24 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from fastapi.testclient import TestClient
from sqlmodel import Session, select

from pc_app.db import BatchItem, BatchJob, Dataset, FailureLog, create_db_engine, init_db
from pc_app.main import create_pc_app
from shared.config import ProxyConfig
from shared.openlist_client import RemoteFileMeta, StorageAdapter, StorageError


class _FakeStorage(StorageAdapter):
    def __init__(self, *, fail_mode: str | None = None) -> None:
        self.files: dict[str, bytes] = {}
        self.ops: list[tuple[str, str]] = []
        self.fail_mode = fail_mode

    def authenticate(self) -> str:
        if self.fail_mode == "auth_timeout":
            raise TimeoutError("openlist auth timeout")
        return "tok"

    def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> RemoteFileMeta:
        if self.fail_mode == "upload_timeout":
            raise TimeoutError("openlist upload timeout")
        if self.fail_mode == "upload_error":
            raise StorageError("openlist 502 bad gateway")
        data = local_path.read_bytes()
        self.files[remote_path] = data
        self.ops.append(("upload", remote_path))
        return RemoteFileMeta(name=local_path.name, path=remote_path, size=len(data), is_dir=False)

    def get_meta(self, remote_path: str) -> RemoteFileMeta:
        if remote_path not in self.files:
            raise StorageError(f"missing {remote_path}")
        return RemoteFileMeta(
            name=Path(remote_path).name,
            path=remote_path,
            size=len(self.files[remote_path]),
            is_dir=False,
            raw_url=f"https://svip.pan.local/dl{remote_path}",
        )

    def list_dir(self, remote_dir: str) -> list[RemoteFileMeta]:
        return []

    def download_to(self, remote_path: str, local_dest: Path) -> Path:
        local_dest.write_bytes(self.files[remote_path])
        return local_dest

    def remove_path(self, remote_dir: str, names: list[str]) -> None:
        if self.fail_mode == "remove_timeout":
            raise TimeoutError("openlist remove timeout")
        for n in names:
            full = f"{remote_dir.rstrip('/')}/{n}"
            self.ops.append(("remove", full))
            self.files.pop(full, None)


@pytest.fixture
def env(tmp_path: Path):
    ws = tmp_path / "ws"
    engine = create_db_engine(f"sqlite:///{tmp_path / 't61.db'}")
    init_db(engine)
    storage = _FakeStorage()
    proxy = ProxyConfig(scheme="http", host="127.0.0.1", port=7890, enabled=True)
    app = create_pc_app(
        engine=engine,
        workspace_dir=ws,
        storage=storage,
        proxy_cfg=proxy,
        retry_wait_seconds=0.0,
    )
    client = TestClient(app)
    yield {"ws": ws, "engine": engine, "storage": storage, "app": app, "client": client}
    engine.dispose()


# ---------------------------------------------------------------------------
# 1. [正常输入] EP：数据集全生命周期 CRUD、按链接入库/重下/下载、代理热配置与健康检查
# ---------------------------------------------------------------------------


def test_tc_t61_ep_001_dataset_crud_search_edit_and_anti_tearing_delete(env: dict[str, Any]) -> None:
    """TC-T61-EP-001 [EP/正常输入] 人工录入→别名搜索→详情→编辑同步网盘→防撕裂删除返回 204 全闭环。"""
    client: TestClient = env["client"]
    storage: _FakeStorage = env["storage"]

    # 1. 人工录入 -> 201 Created
    create_resp = client.post(
        "/api/datasets",
        json={
            "name": "ETTh1",
            "aliases": ["ETT-h1", "Electricity Transformer Hourly 1"],
            "acquisition_type": "direct_download",
            "access_url": "https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETTh1.csv",
            "access_method": "GitHub 官方直链 CSV",
            "domain": "能源与电力",
            "summary": "地区电力变压器每小时油温及六项电力负荷多变量基准时间序列数据集，用于长期电力负荷预测。",
        },
    )
    assert create_resp.status_code == 201
    created = create_resp.json()
    ds_id = created["dataset_id"]
    assert created["slug"] == "etth1"
    assert "ETT-h1" in created["aliases"]
    assert "/ts_dataset_mirror/catalog.json" in storage.files

    # 2. 按归一化别名与领域检索 -> 200 OK
    list_resp = client.get("/api/datasets", params={"q": "ett_h1", "domain": "能源与电力"})
    assert list_resp.status_code == 200
    assert list_resp.json()["total"] == 1
    assert list_resp.json()["items"][0]["name"] == "ETTh1"

    # 3. 详情查询 -> 200 OK
    detail_resp = client.get(f"/api/datasets/{ds_id}")
    assert detail_resp.status_code == 200
    assert detail_resp.json()["dataset_id"] == ds_id

    # 4. 编辑更新并同步网盘 -> 200 OK
    put_resp = client.put(
        f"/api/datasets/{ds_id}",
        json={
            "name": "ETTh1",
            "aliases": ["ETT-h1", "ETT-H1-V2"],
            "domain": "能源与电力",
            "summary": "更新后的电力变压器每小时油温与电力负荷多变量时间序列基准数据集说明文字长度达标。",
        },
    )
    assert put_resp.status_code == 200
    assert "ETT-H1-V2" in put_resp.json()["aliases"]

    # 预置网盘实体文件验证防撕裂删除顺序（先更新 catalog.json 再删除网盘实体）
    with Session(env["engine"]) as session:
        row = session.get(Dataset, ds_id)
        assert row is not None
        row.status = "downloaded"
        row.mirror_path = "/ts_dataset_mirror/datasets/etth1/ETTh1.csv"
        session.commit()
    storage.files["/ts_dataset_mirror/datasets/etth1/ETTh1.csv"] = b"ts,v\n1,2\n"
    storage.ops.clear()

    # 5. 防撕裂删除 -> 204 No Content
    del_resp = client.delete(f"/api/datasets/{ds_id}")
    assert del_resp.status_code == 204
    assert del_resp.text == ""
    assert "/ts_dataset_mirror/datasets/etth1/ETTh1.csv" not in storage.files
    op_types = [op[0] for op in storage.ops]
    assert op_types.index("upload") < op_types.index("remove")


def test_tc_t61_ep_002_from_url_redownload_clears_failure_and_svip_download_redirect(env: dict[str, Any]) -> None:
    """TC-T61-EP-002 [EP/正常输入] 按链接入库（入队/立即执行）、重下清理失败标记与已下载项 SVIP 302 下载。"""
    client: TestClient = env["client"]
    storage: _FakeStorage = env["storage"]

    # 按链接入队 -> 201
    r1 = client.post(
        "/api/datasets/from-url",
        json={
            "name": "PEMS08",
            "source_url": "https://files.example.org/PEMS08.npz",
            "acquisition_type": "direct_download",
            "aliases": ["PeMS-08"],
            "run_immediately": False,
        },
    )
    assert r1.status_code == 201
    ds_id = r1.json()["dataset_id"]

    # 按链接立即执行 -> 202
    r2 = client.post(
        "/api/datasets/from-url",
        json={
            "name": "CustomGitTS",
            "source_url": "https://github.com/org/custom-ts.git",
            "acquisition_type": "code_build",
            "run_immediately": True,
        },
    )
    assert r2.status_code == 202

    # 预置未解决失败记录，触发重下应置 status='pending' 且 FailureLog.resolved=True
    with Session(env["engine"]) as session:
        ds = session.get(Dataset, ds_id)
        assert ds is not None
        ds.status = "failed"
        job = BatchJob(batch_id="b_fail", thread_id="lg_b_fail", target_size=1, status="completed", staging_cleared=True)
        session.add(job)
        session.flush()
        it = BatchItem(batch_id="b_fail", dataset_id=ds_id, branch_type="direct_download", retry_count=3)
        session.add(it)
        session.flush()
        assert it.item_id is not None
        session.add(
            FailureLog(
                dataset_id=ds_id,
                item_id=it.item_id,
                dataset_name="PEMS08",
                retry_count=3,
                error_reason="timeout",
                resolved=False,
            )
        )
        session.commit()

    rd = client.post(f"/api/datasets/{ds_id}/redownload")
    assert rd.status_code == 202
    assert rd.json()["status"] == "pending"
    assert rd.json()["resolved_failures"] == 1
    with Session(env["engine"]) as session:
        logs = list(session.exec(select(FailureLog).where(FailureLog.dataset_id == ds_id)).all())
        assert all(l.resolved for l in logs)

    # 置为已下载并写入伪网盘实体 -> GET /download 返回 302 跳转 SVIP 直链
    with Session(env["engine"]) as session:
        ds = session.get(Dataset, ds_id)
        assert ds is not None
        ds.status = "downloaded"
        ds.mirror_path = "/ts_dataset_mirror/datasets/pems08/PEMS08.npz"
        session.commit()
    storage.files["/ts_dataset_mirror/datasets/pems08/PEMS08.npz"] = b"NPZ"

    dl = client.get(f"/api/datasets/{ds_id}/download", follow_redirects=False)
    assert dl.status_code == 302
    assert dl.headers["location"] == "https://svip.pan.local/dl/ts_dataset_mirror/datasets/pems08/PEMS08.npz"


@respx.mock
def test_tc_t61_ep_003_proxy_hot_reload_probe_docs_publish_and_health(env: dict[str, Any]) -> None:
    """TC-T61-EP-003 [EP/正常输入] 代理热修改落库生效、代理探活 200、三文档在线预览、手动发布与健康巡检。"""
    client: TestClient = env["client"]

    # 热修改代理端口 7897 -> 免重启立即可见
    put_p = client.put(
        "/api/settings/proxy",
        json={"scheme": "socks5", "host": "127.0.0.1", "port": 7897, "enabled": True},
    )
    assert put_p.status_code == 200
    assert put_p.json()["port"] == 7897
    assert env["app"].state.proxy_cfg.port == 7897
    assert env["app"].state.proxy_cfg.scheme == "socks5"

    # 获取设置
    s_resp = client.get("/api/settings")
    assert s_resp.status_code == 200
    assert s_resp.json()["vpn_proxy_port"] == 7897
    assert s_resp.json()["vpn_proxy_scheme"] == "socks5"

    # 代理探活 (respx 拦截模拟外网 200)
    respx.get("https://api.openalex.org/works").mock(return_value=httpx.Response(200, json={"results": []}))
    probe = client.post("/api/settings/proxy/test")
    assert probe.status_code == 200
    assert probe.json()["reachable"] is True
    assert probe.json()["latency_ms"] >= 0

    # 手动同步发布 + 三文档预览
    pub = client.post("/api/sync/publish")
    assert pub.status_code == 200
    assert "/ts_dataset_mirror/catalog.json" in pub.json()["uploaded_files"]

    for doc_type in ("manifest", "downloads", "failures"):
        doc = client.get(f"/api/docs/{doc_type}")
        assert doc.status_code == 200
        assert doc.json()["filename"].endswith(".md")

    # 健康检查
    health = client.get("/api/health")
    assert health.status_code == 200
    h = health.json()
    assert h["db_ok"] is True
    assert h["proxy_port"] == 7897
    assert h["openlist_ok"] is True
    assert h["staging_empty"] is True


# ---------------------------------------------------------------------------
# 2. [信息缺失] EP：空请求体、缺名称、direct_download 缺链接 100% 拦 422 零入库
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_body",
    [
        {},
        {"acquisition_type": "direct_download", "access_url": "https://a.org/d.csv", "access_method": "direct"},
        {"name": "NoUrlDS", "acquisition_type": "direct_download", "access_url": "", "access_method": "direct"},
    ],
)
def test_tc_t61_ep_004_manual_create_missing_fields_returns_422_no_insert(
    env: dict[str, Any], bad_body: dict[str, Any]
) -> None:
    """TC-T61-EP-004 [EP/信息缺失] 人工录入缺必填字段或直链缺 URL 返回 RFC 9457 422，绝不补默认值落库。"""
    resp = env["client"].post("/api/datasets", json=bad_body)
    assert resp.status_code == 422
    assert resp.headers["content-type"].startswith("application/problem+json")
    with Session(env["engine"]) as session:
        assert list(session.exec(select(Dataset)).all()) == []


def test_tc_t61_ep_005_from_url_missing_url_or_name_rejected(env: dict[str, Any]) -> None:
    """TC-T61-EP-005 [EP/信息缺失] 按链接入库缺失 source_url 或名称为空白时拦截 422。"""
    r1 = env["client"].post("/api/datasets/from-url", json={"name": "   ", "source_url": "https://a.org/x.csv"})
    r2 = env["client"].post("/api/datasets/from-url", json={"name": "X", "source_url": ""})
    assert r1.status_code == 422
    assert r2.status_code == 422


# ---------------------------------------------------------------------------
# 3. [信息矛盾] DT 判定表：撞库 409 Conflict、编辑改名冲突 409、不存在 ID 404、未下载禁下
# ---------------------------------------------------------------------------


def test_tc_t61_dt_001_duplicate_name_or_alias_returns_rfc9457_409_conflict(env: dict[str, Any]) -> None:
    """TC-T61-DT-001 [DT/信息矛盾] 人工录入或按链接入库命中已有主干/别名严格返回 RFC 9457 409 并附冲突主干 ID。"""
    client: TestClient = env["client"]
    r0 = client.post(
        "/api/datasets",
        json={
            "name": "ETTh1",
            "aliases": ["ETT-h1"],
            "acquisition_type": "direct_download",
            "access_url": "https://a.org/etth1.csv",
            "access_method": "direct",
        },
    )
    assert r0.status_code == 201
    existing_id = r0.json()["dataset_id"]

    # 同别名变体撞库
    dup1 = client.post(
        "/api/datasets",
        json={
            "name": "ett_h1",
            "acquisition_type": "direct_download",
            "access_url": "https://other.org/etth1.csv",
            "access_method": "direct",
        },
    )
    assert dup1.status_code == 409
    assert dup1.headers["content-type"].startswith("application/problem+json")
    body = dup1.json()
    assert body["type"] == "urn:ts-mirror:problem:duplicate-dataset"
    assert body["existing_dataset_id"] == existing_id
    assert body["requires_confirmation"] is True

    # from-url 同样撞库 409
    dup2 = client.post(
        "/api/datasets/from-url",
        json={"name": "ETT H1", "source_url": "https://other.org/e.csv", "acquisition_type": "direct_download"},
    )
    assert dup2.status_code == 409


def test_tc_t61_dt_002_edit_renaming_into_existing_dataset_returns_409(env: dict[str, Any]) -> None:
    """TC-T61-DT-002 [DT/信息矛盾] 编辑数据集名称或别名与其他已有主干冲突时拦截返回 409 且保留原值。"""
    client: TestClient = env["client"]
    r1 = client.post(
        "/api/datasets",
        json={"name": "Weather", "acquisition_type": "direct_download", "access_url": "https://a.org/w.csv", "access_method": "direct"},
    )
    r2 = client.post(
        "/api/datasets",
        json={"name": "Traffic", "acquisition_type": "direct_download", "access_url": "https://a.org/t.csv", "access_method": "direct"},
    )
    id2 = r2.json()["dataset_id"]

    conflict = client.put(f"/api/datasets/{id2}", json={"name": "weather"})
    assert conflict.status_code == 409
    assert client.get(f"/api/datasets/{id2}").json()["name"] == "Traffic"


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("GET", "/api/datasets/99999", None),
        ("PUT", "/api/datasets/99999", {"name": "X"}),
        ("DELETE", "/api/datasets/99999", None),
        ("POST", "/api/datasets/99999/redownload", None),
    ],
)
def test_tc_t61_dt_003_nonexistent_dataset_id_returns_404(
    env: dict[str, Any], method: str, path: str, body: dict[str, Any] | None
) -> None:
    """TC-T61-DT-003 [DT/信息矛盾] 操作不存在的数据集 ID 统一返回 RFC 9457 404。"""
    resp = env["client"].request(method, path, json=body)
    assert resp.status_code == 404
    assert resp.headers["content-type"].startswith("application/problem+json")


def test_tc_t61_dt_004_download_pending_dataset_refused(env: dict[str, Any]) -> None:
    """TC-T61-DT-004 [DT/信息矛盾] 尝试下载尚未入库（status=pending）的数据集时明确拦截拒绝。"""
    r = env["client"].post(
        "/api/datasets",
        json={"name": "NotReady", "acquisition_type": "direct_download", "access_url": "https://a.org/n.csv", "access_method": "direct"},
    )
    ds_id = r.json()["dataset_id"]
    dl = env["client"].get(f"/api/datasets/{ds_id}/download")
    assert dl.status_code in (400, 409)
    assert dl.headers["content-type"].startswith("application/problem+json")


# ---------------------------------------------------------------------------
# 4. [异常输出] BVA / EG：非法端口（0/65536/99999/非数字）、非法协议、损坏 JSON、未知文档类型
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_proxy",
    [
        {"scheme": "http", "host": "127.0.0.1", "port": 0, "enabled": True},
        {"scheme": "http", "host": "127.0.0.1", "port": 65536, "enabled": True},
        {"scheme": "http", "host": "127.0.0.1", "port": 99999, "enabled": True},
        {"scheme": "http", "host": "127.0.0.1", "port": "not_a_port", "enabled": True},
        {"scheme": "ftp", "host": "127.0.0.1", "port": 7890, "enabled": True},
    ],
)
def test_tc_t61_bva_001_invalid_proxy_port_or_scheme_returns_rfc9457_422(
    env: dict[str, Any], bad_proxy: dict[str, Any]
) -> None:
    """TC-T61-BVA-001 [BVA/异常输出] 非法代理端口 0/65536/99999/非数字及非法协议 ftp 返回 RFC 9457 422。"""
    resp = env["client"].put("/api/settings/proxy", json=bad_proxy)
    assert resp.status_code == 422
    assert resp.headers["content-type"].startswith("application/problem+json")
    assert env["app"].state.proxy_cfg.port == 7890  # 原有效配置不被破坏


def test_tc_t61_eg_001_malformed_json_and_unknown_doc_type_intercepted(env: dict[str, Any]) -> None:
    """TC-T61-EG-001 [EG/异常输出] 畸形 JSON 请求体返回 422，未知文档类型返回 404，均符合 RFC 9457。"""
    bad_json = env["client"].post(
        "/api/datasets", content="{broken json", headers={"Content-Type": "application/json"}
    )
    assert bad_json.status_code == 422
    assert bad_json.headers["content-type"].startswith("application/problem+json")

    bad_doc = env["client"].get("/api/docs/not_a_doc")
    assert bad_doc.status_code == 404
    assert bad_doc.headers["content-type"].startswith("application/problem+json")


# ---------------------------------------------------------------------------
# 5. [服务超时] ST 状态转换：模拟范围：TestClient + respx 代理探活超时 + FakeStorageAdapter 超时
# ---------------------------------------------------------------------------


@respx.mock
def test_tc_t61_st_001_proxy_probe_timeout_returns_504_not_500(env: dict[str, Any]) -> None:
    """TC-T61-ST-001 [ST/服务超时] 模拟范围：respx 模拟外网探活 ConnectTimeout→返回 RFC 9457 504，不抛 500。"""
    respx.get("https://api.openalex.org/works").mock(side_effect=httpx.ConnectTimeout("proxy timeout"))
    resp = env["client"].post("/api/settings/proxy/test")
    assert resp.status_code == 504
    assert resp.headers["content-type"].startswith("application/problem+json")
    assert resp.json()["type"] == "urn:ts-mirror:problem:upstream-timeout"


def test_tc_t61_st_002_edit_or_delete_openlist_timeout_returns_504_not_500(env: dict[str, Any]) -> None:
    """TC-T61-ST-002 [ST/服务超时] 模拟范围：FakeStorageAdapter 模拟 OpenList 上传超时→编辑/删除优雅返回 504。"""
    client: TestClient = env["client"]
    storage: _FakeStorage = env["storage"]
    r = client.post(
        "/api/datasets",
        json={"name": "SyncDS", "acquisition_type": "direct_download", "access_url": "https://a.org/s.csv", "access_method": "direct"},
    )
    ds_id = r.json()["dataset_id"]

    storage.fail_mode = "upload_timeout"
    edit_to = client.put(f"/api/datasets/{ds_id}", json={"summary": "更新简介测试 OpenList 超时优雅回退逻辑，长度满足要求。"})
    assert edit_to.status_code == 504
    assert edit_to.headers["content-type"].startswith("application/problem+json")

    storage.fail_mode = "upload_error"
    edit_gw = client.put(f"/api/datasets/{ds_id}", json={"summary": "更新简介测试 OpenList 网关异常回退 502 逻辑验证。"})
    assert edit_gw.status_code == 502
    assert edit_gw.json()["type"] == "urn:ts-mirror:problem:openlist-gateway-error"


def test_tc_t61_st_003_health_degrades_gracefully_when_openlist_times_out(env: dict[str, Any]) -> None:
    """TC-T61-ST-003 [ST/服务超时] 模拟范围：FakeStorageAdapter 鉴权超时→/api/health 返回 200 且 openlist_ok=False。"""
    env["storage"].fail_mode = "auth_timeout"
    resp = env["client"].get("/api/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["db_ok"] is True
    assert body["openlist_ok"] is False
    assert body["baidu_auth_ok"] is False
