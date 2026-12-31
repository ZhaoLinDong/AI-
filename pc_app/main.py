from __future__ import annotations

from collections import deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
import os
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
import urllib.request

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from sqlalchemy import Engine
from sqlmodel import Session, select

from pc_app.db import BatchJob, create_db_engine, init_db
from pc_app.pipeline.ai_extractor import AIProviderFactory
from pc_app.pipeline.enricher import enrich_pending_datasets
from pc_app.routes.batches import router as batches_router
from pc_app.routes.datasets import enrich_router, router as datasets_router
from pc_app.routes.pages import router as pages_router
from pc_app.routes.papers import (
    _DEFAULT_KEYWORDS,
    _run_fetch_job,
    create_pipeline_state,
    router as papers_router,
)
from pc_app.routes.settings import router as settings_router
from pc_app.scheduler import MirrorScheduler
from shared.config import AppSettings, MissingConfigError, ProxyConfig, ProxyConfigService
from shared.errors import register_problem_handlers
from shared.openlist_client import OpenListClient

SHARED_STATIC_DIR = Path(__file__).resolve().parents[1] / "shared" / "static"


def _detect_initial_proxy(settings: AppSettings) -> ProxyConfig:
    if not os.environ.get("TSM_VPN_PROXY_PORT"):
        try:
            sys_proxies = urllib.request.getproxies()
            raw_url = sys_proxies.get("https") or sys_proxies.get("http") or ""
            if raw_url:
                parsed = urlparse(raw_url if "://" in raw_url else f"http://{raw_url}")
                scheme = parsed.scheme.lower()
                if scheme in ("http", "socks5") and parsed.hostname and parsed.port:
                    return ProxyConfig(
                        scheme=scheme,  # type: ignore[arg-type]
                        host=parsed.hostname,
                        port=parsed.port,
                        enabled=settings.vpn_proxy_enabled,
                    )
        except Exception:
            pass
    return ProxyConfig(
        scheme=settings.vpn_proxy_scheme,
        host=settings.vpn_proxy_host,
        port=settings.vpn_proxy_port,
        enabled=settings.vpn_proxy_enabled,
    )


def create_pc_app(
    *,
    engine: Engine | None = None,
    workspace_dir: Path | None = None,
    staging_dir: Path | None = None,
    ai_client: Any = None,
    storage: Any = None,
    search_client: Any = None,
    proxy_cfg: ProxyConfig | None = None,
    retry_wait_seconds: float = 0.5,
    enable_scheduler: bool = True,
) -> FastAPI:
    settings = AppSettings()
    resolved_ws = workspace_dir or settings.workspace_dir
    resolved_ws.mkdir(parents=True, exist_ok=True)
    for sub in ("db", "raw_pdfs", "staging_datasets", "docs"):
        (resolved_ws / sub).mkdir(parents=True, exist_ok=True)

    if engine is None:
        db_path = resolved_ws / "db" / "mirror.db"
        engine = create_db_engine(f"sqlite:///{db_path}")
        init_db(engine)

    # 意外断电/进程中断重启恢复：将孤儿 running 批次自动转为 paused_cleanup，避免死锁暂存清理按钮
    with Session(engine) as session:
        orphans = list(session.exec(select(BatchJob).where(BatchJob.status.in_(["planning", "running"]))).all())
        if orphans:
            for oj in orphans:
                oj.status = "paused_cleanup" if oj.status == "running" else "failed"
            session.commit()

    resolved_proxy = proxy_cfg
    if resolved_proxy is None:
        with Session(engine) as session:
            try:
                resolved_proxy = ProxyConfigService(session).get_proxy()
            except MissingConfigError:
                resolved_proxy = _detect_initial_proxy(settings)

    resolved_storage = storage
    if resolved_storage is None and settings.openlist_username.strip() and settings.openlist_password.strip():
        resolved_storage = OpenListClient(
            base_url=settings.openlist_url,
            username=settings.openlist_username,
            password=settings.openlist_password,
        )

    resolved_ai = ai_client
    if (
        resolved_ai is None
        and settings.llm_api_key.strip()
        and settings.llm_base_url.strip()
        and settings.llm_model.strip()
    ):
        resolved_ai = AIProviderFactory.from_env(settings, proxy_cfg=resolved_proxy)

    pipeline_logs: deque[str] = deque(maxlen=200)
    pipeline_state = create_pipeline_state()

    def _scheduled_fetch() -> None:
        _run_fetch_job(
            engine=engine,
            source_keys=["openalex_iclr", "openalex_tkde", "cn_cjc", "cn_jos"],
            keywords=list(_DEFAULT_KEYWORDS),
            force_full=False,
            proxy_cfg=app.state.proxy_cfg,
            retry_wait_seconds=app.state.retry_wait_seconds,
            workspace_dir=resolved_ws,
            staging_dir=app.state.staging_dir,
            ai_client=app.state.ai_client,
            storage=app.state.storage,
            openlist_root=app.state.openlist_root,
            pipeline_logs=pipeline_logs,
            pipeline_state=pipeline_state,
        )

    def _scheduled_enrich() -> None:
        if app.state.ai_client is None:
            return
        with Session(engine) as session:
            enrich_pending_datasets(
                session,
                storage=app.state.storage,
                local_docs_dir=resolved_ws / "docs",
                ai_client=app.state.ai_client,
                search_client=app.state.search_client,
                proxy_cfg=app.state.proxy_cfg,
                retry_wait_seconds=app.state.retry_wait_seconds,
                remote_root=app.state.openlist_root,
            )

    scheduler = MirrorScheduler(
        engine=engine,
        paper_fetch_fn=_scheduled_fetch,
        enrich_fn=_scheduled_enrich,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if enable_scheduler:
            scheduler.start()
        try:
            yield
        finally:
            scheduler.shutdown()

    app = FastAPI(
        title="TS-MIRROR Local Control & Acquisition API",
        version="0.1.0",
        lifespan=lifespan,
    )
    register_problem_handlers(app)

    app.state.engine = engine
    app.state.workspace_dir = resolved_ws
    app.state.staging_dir = staging_dir or (resolved_ws / "staging_datasets")
    app.state.openlist_root = settings.openlist_root
    app.state.llm_base_url = settings.llm_base_url
    app.state.llm_model = settings.llm_model
    app.state.llm_use_proxy = settings.llm_use_proxy
    app.state.ai_client = resolved_ai
    app.state.storage = resolved_storage
    app.state.search_client = search_client
    app.state.proxy_cfg = resolved_proxy
    app.state.retry_wait_seconds = retry_wait_seconds
    app.state.pipeline_logs = pipeline_logs
    app.state.pipeline_state = pipeline_state
    app.state.scheduler = scheduler

    if SHARED_STATIC_DIR.is_dir():
        app.mount("/static", StaticFiles(directory=str(SHARED_STATIC_DIR)), name="static")

    app.include_router(papers_router)
    app.include_router(datasets_router)
    app.include_router(enrich_router)
    app.include_router(batches_router)
    app.include_router(settings_router)
    app.include_router(pages_router)
    return app
