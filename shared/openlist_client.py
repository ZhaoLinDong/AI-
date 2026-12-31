from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import quote

import httpx
from pydantic import BaseModel
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_fixed

from shared.config import MissingConfigError


class StorageError(RuntimeError):
    pass


class StorageSizeConflictError(StorageError):
    def __init__(self, remote_path: str, expected_size: int, actual_size: int) -> None:
        self.remote_path = remote_path
        self.expected_size = expected_size
        self.actual_size = actual_size
        super().__init__(
            f"远端文件体积冲突 ({remote_path}): 本地预期 {expected_size}B，远端实测 {actual_size}B"
        )


class _RetryableGatewayError(StorageError):
    pass


class RemoteFileMeta(BaseModel):
    name: str
    path: str
    size: int
    is_dir: bool
    raw_url: str = ""


class StorageAdapter(Protocol):
    def authenticate(self) -> str: ...
    def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> RemoteFileMeta: ...
    def get_meta(self, remote_path: str) -> RemoteFileMeta: ...
    def list_dir(self, remote_dir: str) -> list[RemoteFileMeta]: ...
    def download_to(self, remote_path: str, local_dest: Path) -> Path: ...
    def remove_path(self, remote_dir: str, names: list[str]) -> None: ...


class OpenListClient:
    def __init__(
        self,
        base_url: str = "http://127.0.0.1:5244",
        *,
        username: str = "",
        password: str = "",
        token: str = "",
        timeout: float = 30.0,
        retry_wait_seconds: float = 1.0,
        throttle_seconds: float = 0.2,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.token = token
        self.retry_wait_seconds = retry_wait_seconds
        self.throttle_seconds = throttle_seconds
        self._client = httpx.Client(proxy=None, trust_env=False, timeout=timeout, follow_redirects=True)

    def close(self) -> None:
        self._client.close()

    def _auth_headers(self) -> dict[str, str]:
        if not self.token:
            self.authenticate()
        return {"Authorization": self.token}

    def _send(
        self, method: str, path: str, *, upload: Path | None = None,
        download: Path | None = None, **kwargs: Any,
    ) -> httpx.Response:
        if self.throttle_seconds > 0:
            time.sleep(self.throttle_seconds)
        url = path if path.startswith("http") else f"{self.base_url}{path}"
        retrying = Retrying(
            stop=stop_after_attempt(3),
            wait=wait_fixed(self.retry_wait_seconds),
            retry=retry_if_exception_type((httpx.TimeoutException, _RetryableGatewayError)),
            reraise=True,
        )
        try:
            for attempt in retrying:
                with attempt:
                    if upload is not None:
                        # 每次重试都重新打开文件，确保从字节 0 发送。
                        with upload.open("rb") as body:
                            resp = self._client.request(method, url, content=body, **kwargs)
                    elif download is not None:
                        with self._client.stream(method, url, **kwargs) as resp:
                            if resp.is_success:
                                with download.open("wb") as out:
                                    for chunk in resp.iter_bytes(chunk_size=256 * 1024):
                                        out.write(chunk)
                    else:
                        resp = self._client.request(method, url, **kwargs)
                    if resp.status_code in (502, 503, 504) or (download is not None and resp.status_code == 500):
                        raise _RetryableGatewayError(f"OpenList 网关瞬时故障 HTTP {resp.status_code}")
                    return resp
        except httpx.TimeoutException as exc:
            raise StorageError(f"OpenList 请求超时: {exc}") from exc
        except _RetryableGatewayError as exc:
            raise StorageError(str(exc)) from exc
        except httpx.RequestError as exc:
            raise StorageError(f"OpenList 连接失败: {exc}") from exc
        raise StorageError("OpenList 请求失败")

    def _parse_api_json(self, resp: httpx.Response) -> dict[str, Any]:
        try:
            payload = resp.json()
        except ValueError as exc:
            raise StorageError(f"OpenList 返回非 JSON 异常响应 (HTTP {resp.status_code})") from exc
        if not isinstance(payload, dict) or payload.get("code") != 200:
            msg = payload.get("message", "unknown error") if isinstance(payload, dict) else str(payload)
            raise StorageError(f"OpenList API 报错: {msg}")
        return payload.get("data") or {}

    def authenticate(self) -> str:
        if not self.username or not self.password:
            raise MissingConfigError("缺少 OpenList 登录凭据（username/password），请先在本地 .env 配置。")
        resp = self._send("POST", "/api/auth/login", json={"username": self.username, "password": self.password})
        data = self._parse_api_json(resp)
        token = data.get("token", "")
        if not token:
            raise StorageError("OpenList 登录响应缺少 token 字段")
        self.token = token
        return token

    def upload_file(self, local_path: Path, remote_path: str, *, verify_size: bool = True) -> RemoteFileMeta:
        size = local_path.stat().st_size
        headers = {
            **self._auth_headers(),
            "File-Path": quote(remote_path, safe="/"),
            "Content-Length": str(size),
        }
        # OpenList 接收本地文件后须等待网盘端完成写入才会返回响应。
        timeout = httpx.Timeout(self._client.timeout)
        if timeout.read is not None:
            timeout.read = max(timeout.read, min(1800.0, size / (4 * 1024**2)))
        resp = self._send("PUT", "/api/fs/put", headers=headers, upload=local_path, timeout=timeout)
        self._parse_api_json(resp)
        meta = self.get_meta(remote_path)
        if verify_size and meta.size != size:
            raise StorageSizeConflictError(remote_path, expected_size=size, actual_size=meta.size)
        return meta

    def get_meta(self, remote_path: str) -> RemoteFileMeta:
        resp = self._send("POST", "/api/fs/get", headers=self._auth_headers(), json={"path": remote_path})
        data = self._parse_api_json(resp)
        return RemoteFileMeta(
            name=data["name"],
            path=remote_path,
            size=int(data.get("size", 0)),
            is_dir=bool(data.get("is_dir", False)),
            raw_url=data.get("raw_url", ""),
        )

    def list_dir(self, remote_dir: str) -> list[RemoteFileMeta]:
        resp = self._send(
            "POST",
            "/api/fs/list",
            headers=self._auth_headers(),
            json={"path": remote_dir, "refresh": True},
        )
        data = self._parse_api_json(resp)
        items = data.get("content") or []
        base = remote_dir.rstrip("/")
        return [
            RemoteFileMeta(
                name=item["name"],
                path=f"{base}/{item['name']}",
                size=int(item.get("size", 0)),
                is_dir=bool(item.get("is_dir", False)),
            )
            for item in items
        ]

    def download_to(self, remote_path: str, local_dest: Path) -> Path:
        meta = self.get_meta(remote_path)
        download_url = meta.raw_url or f"{self.base_url}/d{remote_path}"
        local_dest.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = local_dest.with_name(f"{local_dest.name}.part")
        try:
            resp = self._send("GET", download_url, headers={"User-Agent": "pan.baidu.com"}, download=tmp_path)
            if not resp.is_success:
                raise StorageError(f"OpenList 下载失败 HTTP {resp.status_code}")
            tmp_path.replace(local_dest)
        finally:
            tmp_path.unlink(missing_ok=True)
        return local_dest

    def remove_path(self, remote_dir: str, names: list[str]) -> None:
        resp = self._send(
            "POST",
            "/api/fs/remove",
            headers=self._auth_headers(),
            json={"dir": remote_dir, "names": names},
        )
        self._parse_api_json(resp)
