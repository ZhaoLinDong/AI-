from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import httpx
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlmodel import Session


DEFAULT_MAX_BATCH_BYTES = 80 * 1024 * 1024 * 1024  # 80 GiB
DEFAULT_BUILDER_PYTHON = r"D:\conda_envs\ts_builder\python.exe"


class MissingConfigError(ValueError):
    pass


class ProxyConfig(BaseModel):
    scheme: Literal["http", "socks5"] = "http"
    host: str = "127.0.0.1"
    port: int = Field(..., ge=1, le=65535)
    enabled: bool = True

    @property
    def url(self) -> str | None:
        return f"{self.scheme}://{self.host}:{self.port}" if self.enabled else None


class AppSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="TSM_", env_file=".env", extra="ignore")

    pc_host: str = "127.0.0.1"
    pc_port: int = 8000
    lab_host: str = "127.0.0.1"
    lab_port: int = 8100
    openlist_url: str = "http://127.0.0.1:5244"
    openlist_username: str = "admin"
    openlist_password: str = ""
    openlist_root: str = "/ts_dataset_mirror"
    vpn_proxy_scheme: Literal["http", "socks5"] = "http"
    vpn_proxy_host: str = "127.0.0.1"
    vpn_proxy_port: int = 7890
    vpn_proxy_enabled: bool = True
    llm_base_url: str = "https://api.deepseek.com/v1"
    llm_api_key: str = ""
    llm_model: str = "deepseek-chat"
    llm_use_proxy: bool = False
    workspace_dir: Path = Path("workspace_data")
    max_batch_bytes: int = DEFAULT_MAX_BATCH_BYTES
    builder_python: str = DEFAULT_BUILDER_PYTHON


class ProxyConfigService:
    KEYS = ("vpn_proxy_scheme", "vpn_proxy_host", "vpn_proxy_port", "vpn_proxy_enabled")

    def __init__(self, session: Session) -> None:
        self._session = session

    def get_proxy(self) -> ProxyConfig:
        from pc_app.db import SystemSetting

        values = {
            key: row.config_value
            for key in self.KEYS
            if (row := self._session.get(SystemSetting, key)) is not None
        }
        if "vpn_proxy_port" not in values or not values["vpn_proxy_port"].strip():
            raise MissingConfigError("缺少必填配置项 vpn_proxy_port，请先在系统设置中配置本地 VPN 代理端口。")

        return ProxyConfig(
            scheme=values.get("vpn_proxy_scheme", "http"),  # type: ignore[arg-type]
            host=values.get("vpn_proxy_host", "127.0.0.1"),
            port=int(values["vpn_proxy_port"]),
            enabled=values.get("vpn_proxy_enabled", "true").lower() == "true",
        )

    def save_proxy(self, cfg: ProxyConfig) -> ProxyConfig:
        from pc_app.db import SystemSetting

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        pairs = {
            "vpn_proxy_scheme": cfg.scheme,
            "vpn_proxy_host": cfg.host,
            "vpn_proxy_port": str(cfg.port),
            "vpn_proxy_enabled": "true" if cfg.enabled else "false",
        }
        for key, value in pairs.items():
            existing = self._session.get(SystemSetting, key)
            if existing is None:
                self._session.add(SystemSetting(config_key=key, config_value=value, updated_at=now))
            else:
                existing.config_value = value
                existing.updated_at = now
        self._session.commit()
        return cfg


class HttpClientFactory:
    _DEFAULT_HEADERS = {
        "User-Agent": "TS-MIRROR/0.1 (Time Series Dataset Mirror; mailto:research@local.invalid)",
    }

    @staticmethod
    def build_client(
        channel: Literal["overseas", "domestic"],
        proxy_cfg: ProxyConfig | None = None,
        timeout: float = 30.0,
    ) -> httpx.Client:
        granular_timeout = httpx.Timeout(connect=min(15.0, timeout), read=timeout, write=timeout, pool=min(15.0, timeout))
        if channel == "domestic":
            if proxy_cfg is not None:
                raise ValueError("国内直连通道禁止传入海外代理配置。")
            return httpx.Client(
                proxy=None,
                trust_env=False,
                timeout=granular_timeout,
                follow_redirects=True,
                headers=HttpClientFactory._DEFAULT_HEADERS,
            )

        proxy_url = proxy_cfg.url if proxy_cfg is not None else None
        return httpx.Client(
            proxy=proxy_url,
            trust_env=False,
            timeout=granular_timeout,
            follow_redirects=True,
            headers=HttpClientFactory._DEFAULT_HEADERS,
        )
