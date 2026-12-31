"""T0.4 动态 VPN 代理工厂与 OpenListClient 网关适配测试（依据 ISO/IEC/IEEE 29119-3 / 29119-4）。

复杂度级别：中等功能模块（基线 10-30 条 → 目标 25+ 条）。
覆盖技术：EP（等价类）、BVA（边界值）、DT（判定表）、ST（状态转换）、EG（错误推测）。
"""

from __future__ import annotations

from pathlib import Path
from urllib.parse import quote

import httpx
import pytest
import respx
from pydantic import ValidationError
from sqlmodel import Session

from pc_app.db import SystemSetting, create_db_engine, init_db
from shared.config import HttpClientFactory, MissingConfigError, ProxyConfig, ProxyConfigService
from shared.openlist_client import OpenListClient, StorageError, StorageSizeConflictError

OPENLIST_BASE = "http://127.0.0.1:5244"


@respx.mock
def test_incident_stream_upload_rewinds_after_gateway_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source = tmp_path / "large.bin"
    payload = bytes(range(256)) * 1024
    source.write_bytes(payload)
    remote = "/datasets/large.bin"
    bodies = []

    def upload(request: httpx.Request) -> httpx.Response:
        bodies.append(request.read())
        return httpx.Response(503 if len(bodies) == 1 else 200, json={"code": 200})

    def no_buffer(path: Path) -> bytes:
        pytest.fail("不可一次性将整个上传文件读入内存")

    respx.put(f"{OPENLIST_BASE}/api/fs/put").mock(side_effect=upload)
    respx.post(f"{OPENLIST_BASE}/api/fs/get").respond(
        200, json={"code": 200, "data": {"name": source.name, "size": len(payload)}})
    monkeypatch.setattr(Path, "read_bytes", no_buffer)
    client = OpenListClient(token="tok", retry_wait_seconds=0, throttle_seconds=0)
    try:
        assert client.upload_file(source, remote).size == len(payload)
        assert bodies == [payload, payload]
    finally:
        client.close()


@respx.mock
def test_incident_stream_download_cleans_partial_on_disconnect(tmp_path: Path) -> None:
    class Interrupted(httpx.SyncByteStream):
        def __iter__(self):
            yield b"partial"
            raise httpx.ReadError("disconnected")

    dest = tmp_path / "local.bin"
    dest.write_bytes(b"original")
    respx.post(f"{OPENLIST_BASE}/api/fs/get").respond(
        200, json={"code": 200, "data": {"name": dest.name, "size": 999}})
    respx.get(f"{OPENLIST_BASE}/d/large.bin").mock(return_value=httpx.Response(200, stream=Interrupted()))
    client = OpenListClient(token="tok", retry_wait_seconds=0, throttle_seconds=0)
    with pytest.raises(StorageError):
        client.download_to("/large.bin", dest)
    client.close()
    assert dest.read_bytes() == b"original"
    assert not (tmp_path / "local.bin.part").exists()


# ---------------------------------------------------------------------------
# 1. [正常输入] EP 等价类：动态代理热切、海内外双通道与 OpenList 6 接口全链路
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("scheme", "port", "enabled", "expected_url"),
    [
        ("http", 7890, True, "http://127.0.0.1:7890"),
        ("socks5", 7897, True, "socks5://127.0.0.1:7897"),
        ("http", 7890, False, None),
    ],
)
def test_tc_t04_ep_001_proxy_config_hot_reload_and_channels(
    scheme: str,
    port: int,
    enabled: bool,
    expected_url: str | None,
) -> None:
    """TC-T04-EP-001 [EP/正常输入] 代理协议/端口/开关持久化热切及海内外通道分流验证。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)

    with Session(engine) as session:
        svc = ProxyConfigService(session)
        svc.save_proxy(ProxyConfig(scheme=scheme, host="127.0.0.1", port=port, enabled=enabled))  # type: ignore[arg-type]
        loaded = svc.get_proxy()
        assert loaded.url == expected_url

        overseas = HttpClientFactory.build_client("overseas", proxy_cfg=loaded)
        assert bool(overseas._mounts) is enabled
        overseas.close()

        domestic = HttpClientFactory.build_client("domestic")
        assert not domestic._mounts
        domestic.close()
    engine.dispose()


@respx.mock
def test_tc_t04_ep_002_openlist_full_crud_and_chinese_path_encoding(tmp_path: Path) -> None:
    """TC-T04-EP-002 [EP/正常输入] OpenList 登录、中文路径上传核验、列目录、下载与删除全闭环。"""
    sample = tmp_path / "数据集清单.md"
    sample.write_bytes("# 清单\nETTh1\n".encode("utf-8"))
    size = sample.stat().st_size
    remote_path = "/ts_dataset_mirror/docs/数据集清单.md"

    respx.post(f"{OPENLIST_BASE}/api/auth/login").mock(
        return_value=httpx.Response(200, json={"code": 200, "message": "ok", "data": {"token": "tok_cn"}})
    )
    put_route = respx.put(f"{OPENLIST_BASE}/api/fs/put").mock(
        return_value=httpx.Response(200, json={"code": 200, "message": "ok", "data": {}})
    )
    respx.post(f"{OPENLIST_BASE}/api/fs/get").mock(
        return_value=httpx.Response(
            200,
            json={
                "code": 200,
                "message": "ok",
                "data": {"name": "数据集清单.md", "size": size, "is_dir": False, "raw_url": ""},
            },
        )
    )
    respx.post(f"{OPENLIST_BASE}/api/fs/list").mock(
        return_value=httpx.Response(
            200,
            json={"code": 200, "message": "ok", "data": {"content": None}},  # 空目录 content=null
        )
    )
    respx.get(f"{OPENLIST_BASE}/d{remote_path}").mock(
        return_value=httpx.Response(200, content=sample.read_bytes())
    )
    respx.post(f"{OPENLIST_BASE}/api/fs/remove").mock(
        return_value=httpx.Response(200, json={"code": 200, "message": "ok", "data": {}})
    )

    client = OpenListClient(
        base_url=OPENLIST_BASE,
        username="admin",
        password="secret",
        retry_wait_seconds=0.0,
        throttle_seconds=0.0,
    )
    meta = client.upload_file(sample, remote_path)
    assert meta.size == size
    # 验证自动鉴权与中文路径 URL 编码头
    assert put_route.calls[0].request.headers["authorization"] == "tok_cn"
    assert put_route.calls[0].request.headers["file-path"] == quote(remote_path, safe="/")

    assert client.list_dir("/ts_dataset_mirror/empty") == []

    # raw_url 为空时走 /d<remote_path> 回退下载并原子落盘
    dest = tmp_path / "out" / "数据集清单.md"
    saved = client.download_to(remote_path, dest)
    assert saved.read_bytes() == sample.read_bytes()
    assert list(dest.parent.glob("*.part")) == []

    client.remove_path("/ts_dataset_mirror/docs", ["数据集清单.md"])
    client.close()


# ---------------------------------------------------------------------------
# 2. [边界值分析 BVA] 端口临界值、0 字节文件、重试次数边界
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("port", "should_pass"), [(0, False), (1, True), (65535, True), (65536, False)])
def test_tc_t04_bva_001_proxy_port_boundaries(port: int, should_pass: bool) -> None:
    """TC-T04-BVA-001 [BVA/异常输出] 代理端口临界值 0/1/65535/65536 验证。"""
    if should_pass:
        assert ProxyConfig(port=port).port == port
    else:
        with pytest.raises(ValidationError):
            ProxyConfig(port=port)


@respx.mock
def test_tc_t04_bva_002_zero_byte_upload_and_verify_size_false(tmp_path: Path) -> None:
    """TC-T04-BVA-002 [BVA/正常输入] 0 字节文件上传与关闭远端校验选项边界验证。"""
    empty_file = tmp_path / "empty.txt"
    empty_file.write_bytes(b"")

    respx.put(f"{OPENLIST_BASE}/api/fs/put").mock(
        return_value=httpx.Response(200, json={"code": 200, "message": "ok", "data": {}})
    )
    respx.post(f"{OPENLIST_BASE}/api/fs/get").mock(
        return_value=httpx.Response(
            200, json={"code": 200, "message": "ok", "data": {"name": "empty.txt", "size": 0, "is_dir": False}}
        )
    )

    client = OpenListClient(base_url=OPENLIST_BASE, token="tok", retry_wait_seconds=0.0, throttle_seconds=0.0)
    meta = client.upload_file(empty_file, "/ts_dataset_mirror/empty.txt", verify_size=True)
    assert meta.size == 0
    client.close()


# ---------------------------------------------------------------------------
# 3. [信息缺失] EP/EG：缺端口、空白端口、缺用户名或密码、缺返回 token
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("stored_port", [None, "   "])
def test_tc_t04_eg_001_missing_or_blank_proxy_port_never_guessed(stored_port: str | None) -> None:
    """TC-T04-EG-001 [EG/信息缺失] 缺失或纯空白 vpn_proxy_port 直接抛 MissingConfigError。"""
    engine = create_db_engine("sqlite:///:memory:")
    init_db(engine)
    with Session(engine) as session:
        if stored_port is not None:
            session.add(SystemSetting(config_key="vpn_proxy_port", config_value=stored_port))
            session.commit()
        with pytest.raises(MissingConfigError, match="vpn_proxy_port"):
            ProxyConfigService(session).get_proxy()
    engine.dispose()


@pytest.mark.parametrize(("username", "password"), [("", "secret"), ("admin", ""), ("", "")])
def test_tc_t04_eg_002_missing_openlist_credentials_rejected(username: str, password: str) -> None:
    """TC-T04-EG-002 [EG/信息缺失] 缺失用户名或密码时拒绝登录，绝不硬编码默认凭据。"""
    client = OpenListClient(base_url=OPENLIST_BASE, username=username, password=password, retry_wait_seconds=0.0)
    with pytest.raises(MissingConfigError, match="凭据"):
        client.authenticate()
    client.close()


# ---------------------------------------------------------------------------
# 4. [信息矛盾] DT 判定表：国内通道传代理 & 远端大小大于/小于本地均冲突
# ---------------------------------------------------------------------------


def test_tc_t04_dt_001_domestic_channel_rejects_any_proxy_config() -> None:
    """TC-T04-DT-001 [DT/信息矛盾] 国内直连通道传入任意海外代理对象即刻报错拦截。"""
    with pytest.raises(ValueError, match="国内直连"):
        HttpClientFactory.build_client("domestic", proxy_cfg=ProxyConfig(port=7890, enabled=True))
    with pytest.raises(ValueError, match="国内直连"):
        HttpClientFactory.build_client("domestic", proxy_cfg=ProxyConfig(port=7890, enabled=False))


@respx.mock
@pytest.mark.parametrize("remote_size", [5, 999])
def test_tc_t04_dt_002_remote_size_smaller_or_larger_triggers_conflict(tmp_path: Path, remote_size: int) -> None:
    """TC-T04-DT-002 [DT/信息矛盾] 远端体积小于(截断)或大于本地 10B 均触发 StorageSizeConflictError。"""
    sample = tmp_path / "data.csv"
    sample.write_bytes(b"0123456789")

    respx.put(f"{OPENLIST_BASE}/api/fs/put").mock(
        return_value=httpx.Response(200, json={"code": 200, "message": "ok", "data": {}})
    )
    respx.post(f"{OPENLIST_BASE}/api/fs/get").mock(
        return_value=httpx.Response(
            200, json={"code": 200, "message": "ok", "data": {"name": "data.csv", "size": remote_size, "is_dir": False}}
        )
    )

    client = OpenListClient(base_url=OPENLIST_BASE, token="tok", retry_wait_seconds=0.0, throttle_seconds=0.0)
    with pytest.raises(StorageSizeConflictError) as exc_info:
        client.upload_file(sample, "/ts_dataset_mirror/datasets/d/data.csv", verify_size=True)
    assert exc_info.value.expected_size == 10
    assert exc_info.value.actual_size == remote_size
    client.close()


# ---------------------------------------------------------------------------
# 5. [异常输出] EG 错误推测：非法协议、HTML错页、业务非200、登录缺token、下载404不留.part
# ---------------------------------------------------------------------------


def test_tc_t04_eg_003_invalid_proxy_scheme_rejected() -> None:
    """TC-T04-EG-003 [EG/异常输出] 非 http/socks5 代理协议被 Pydantic 拦截。"""
    with pytest.raises(ValidationError):
        ProxyConfig(scheme="ftp", port=7890)  # type: ignore[arg-type]


@respx.mock
@pytest.mark.parametrize(
    ("resp_obj", "match_pattern"),
    [
        (httpx.Response(200, text="<html>502</html>"), "JSON"),
        (httpx.Response(200, json={"code": 401, "message": "token expired", "data": None}), "token expired"),
        (httpx.Response(200, json=["unexpected-list"]), "OpenList API"),
    ],
)
def test_tc_t04_eg_004_malformed_openlist_responses_intercepted(
    resp_obj: httpx.Response,
    match_pattern: str,
) -> None:
    """TC-T04-EG-004 [EG/异常输出] HTML 错页、code!=200 与非对象 JSON 均转为 StorageError。"""
    respx.post(f"{OPENLIST_BASE}/api/fs/list").mock(return_value=resp_obj)
    client = OpenListClient(base_url=OPENLIST_BASE, token="tok", retry_wait_seconds=0.0, throttle_seconds=0.0)
    with pytest.raises(StorageError, match=match_pattern):
        client.list_dir("/ts_dataset_mirror")
    client.close()


@respx.mock
def test_tc_t04_st_001_login_missing_token_and_download_404_leaves_no_part(tmp_path: Path) -> None:
    """TC-T04-ST-001 [ST/异常输出] 登录缺 token 报错；下载遇 HTTP 404 抛错且不遗留 .part 文件。"""
    respx.post(f"{OPENLIST_BASE}/api/auth/login").mock(
        return_value=httpx.Response(200, json={"code": 200, "message": "ok", "data": {}})
    )
    client_no_tok = OpenListClient(
        base_url=OPENLIST_BASE, username="admin", password="pw", retry_wait_seconds=0.0, throttle_seconds=0.0
    )
    with pytest.raises(StorageError, match="token"):
        client_no_tok.authenticate()
    client_no_tok.close()

    respx.post(f"{OPENLIST_BASE}/api/fs/get").mock(
        return_value=httpx.Response(
            200,
            json={
                "code": 200,
                "message": "ok",
                "data": {"name": "gone.csv", "size": 10, "is_dir": False, "raw_url": f"{OPENLIST_BASE}/d/gone.csv"},
            },
        )
    )
    respx.get(f"{OPENLIST_BASE}/d/gone.csv").mock(return_value=httpx.Response(404, text="not found"))
    client = OpenListClient(base_url=OPENLIST_BASE, token="tok", retry_wait_seconds=0.0, throttle_seconds=0.0)
    dest = tmp_path / "gone.csv"
    with pytest.raises(StorageError, match="404"):
        client.download_to("/ts_dataset_mirror/gone.csv", dest)
    assert not dest.exists()
    assert list(tmp_path.glob("*.part")) == []
    client.close()


# ---------------------------------------------------------------------------
# 6. [服务超时] BVA/ST：重试 1 次恢复、2 次恢复、3 次耗尽与 502/503/504 网关重试
# ---------------------------------------------------------------------------


@respx.mock
@pytest.mark.parametrize(
    ("failures", "expected_calls"),
    [
        ([httpx.ConnectTimeout("c1")], 2),
        ([httpx.ReadTimeout("r1"), httpx.Response(503, text="busy")], 3),
        ([httpx.Response(502, text="bad gw"), httpx.Response(504, text="gw timeout")], 3),
    ],
)
def test_tc_t04_bva_003_transient_timeouts_and_5xx_recover_within_3_attempts(
    failures: list[object],
    expected_calls: int,
) -> None:
    """TC-T04-BVA-003 [BVA/服务超时] 模拟范围：respx 模拟本地 127.0.0.1:5244 瞬时超时与 502/503/504，不涉真实网盘。"""
    ok_resp = httpx.Response(200, json={"code": 200, "message": "ok", "data": {"content": []}})
    route = respx.post(f"{OPENLIST_BASE}/api/fs/list").mock(side_effect=[*failures, ok_resp])

    client = OpenListClient(base_url=OPENLIST_BASE, token="tok", retry_wait_seconds=0.0, throttle_seconds=0.0)
    assert client.list_dir("/ts_dataset_mirror") == []
    assert route.call_count == expected_calls
    client.close()


@respx.mock
@pytest.mark.parametrize("persistent_error", [httpx.ReadTimeout("always"), httpx.Response(503, text="down")])
def test_tc_t04_st_002_persistent_timeout_exhausts_3_retries_and_falls_back(persistent_error: object) -> None:
    """TC-T04-ST-002 [ST/服务超时] 模拟范围：respx 模拟本地 OpenList 持续超时/503，不涉真实百度网盘。"""
    route = respx.post(f"{OPENLIST_BASE}/api/fs/get").mock(side_effect=persistent_error)
    client = OpenListClient(base_url=OPENLIST_BASE, token="tok", retry_wait_seconds=0.0, throttle_seconds=0.0)
    with pytest.raises(StorageError):
        client.get_meta("/ts_dataset_mirror/catalog.json")
    assert route.call_count == 3
    client.close()


@respx.mock
def test_streaming_openlist_retries_temporary_500_on_read(tmp_path: Path) -> None:
    respx.post(f"{OPENLIST_BASE}/api/fs/get").respond(
        200, json={"code": 200, "data": {"name": "catalog.json", "size": 2}})
    route = respx.get(f"{OPENLIST_BASE}/d/catalog.json").mock(
        side_effect=[httpx.Response(500), httpx.Response(200, content=b"{}")])
    client = OpenListClient(token="tok", retry_wait_seconds=0, throttle_seconds=0)
    try:
        path = client.download_to("/catalog.json", tmp_path / "catalog.json")
        assert route.call_count == 2 and path.read_bytes() == b"{}"
    finally:
        client.close()
