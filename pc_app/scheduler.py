from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from sqlalchemy import Engine
from sqlmodel import Session

from pc_app.db import SystemSetting

logger = logging.getLogger(__name__)

JOB_PAPER_FETCH = "paper_fetch_job"
JOB_ENRICH_METADATA = "enrich_metadata_job"
SETTING_KEY_FETCH_CRON = "paper_fetch_cron"
SETTING_KEY_ENRICH_CRON = "enrich_metadata_cron"
DEFAULT_FETCH_CRON = "0 2 * * *"
DEFAULT_ENRICH_CRON = "30 3 * * *"
DEFAULT_MISFIRE_GRACE_SECONDS = 300

_JOB_SETTING_MAP: dict[str, tuple[str, str]] = {
    JOB_PAPER_FETCH: (SETTING_KEY_FETCH_CRON, DEFAULT_FETCH_CRON),
    JOB_ENRICH_METADATA: (SETTING_KEY_ENRICH_CRON, DEFAULT_ENRICH_CRON),
}


class InvalidCronError(ValueError):
    pass


def validate_cron_expression(expr: str) -> CronTrigger:
    if not isinstance(expr, str):
        raise InvalidCronError(f"Cron 表达式必须为字符串: {expr!r}")
    cleaned = expr.strip()
    if len(cleaned.split()) != 5:
        raise InvalidCronError(f"非法 5 段 Cron 表达式: {expr!r}")
    try:
        return CronTrigger.from_crontab(cleaned)
    except ValueError as exc:
        raise InvalidCronError(f"非法 Cron 表达式 ({cleaned}): {exc}") from exc


class MirrorScheduler:
    def __init__(
        self,
        *,
        engine: Engine,
        paper_fetch_fn: Callable[[], Any],
        enrich_fn: Callable[[], Any],
        misfire_grace_time: int = DEFAULT_MISFIRE_GRACE_SECONDS,
        job_timeout_seconds: float | None = None,
    ) -> None:
        self._engine = engine
        self._callbacks: dict[str, Callable[[], Any]] = {
            JOB_PAPER_FETCH: paper_fetch_fn,
            JOB_ENRICH_METADATA: enrich_fn,
        }
        self._misfire_grace_time = misfire_grace_time
        self._job_timeout_seconds = job_timeout_seconds
        self._scheduler = BackgroundScheduler(
            job_defaults={
                "coalesce": True,
                "max_instances": 1,
                "misfire_grace_time": misfire_grace_time,
            }
        )
        self._locks: dict[str, threading.Lock] = {
            JOB_PAPER_FETCH: threading.Lock(),
            JOB_ENRICH_METADATA: threading.Lock(),
        }
        self._crons: dict[str, str] = {
            JOB_PAPER_FETCH: DEFAULT_FETCH_CRON,
            JOB_ENRICH_METADATA: DEFAULT_ENRICH_CRON,
        }
        self._error_counts: dict[str, int] = {JOB_PAPER_FETCH: 0, JOB_ENRICH_METADATA: 0}
        self._skipped_concurrent: dict[str, int] = {JOB_PAPER_FETCH: 0, JOB_ENRICH_METADATA: 0}

    @property
    def running(self) -> bool:
        return bool(self._scheduler.running)

    def _load_cron_from_db(self, job_id: str) -> str:
        setting_key, default_cron = _JOB_SETTING_MAP[job_id]
        with Session(self._engine) as session:
            row = session.get(SystemSetting, setting_key)
            raw = (row.config_value if row is not None else "").strip()
        if not raw:
            return default_cron
        try:
            validate_cron_expression(raw)
            return raw
        except InvalidCronError:
            logger.warning("配置项 %s=%r 非法，回退采用默认 Cron %s", setting_key, raw, default_cron)
            return default_cron

    def _safe_run(self, job_id: str) -> str:
        lock = self._locks[job_id]
        if not lock.acquire(blocking=False):
            self._skipped_concurrent[job_id] += 1
            logger.warning("作业 %s 正在执行中，检测到并发重入冲突，安全跳过本次触发。", job_id)
            return "skipped_concurrent"

        fn = self._callbacks[job_id]
        try:
            if self._job_timeout_seconds is None:
                try:
                    fn()
                    return "ok"
                except Exception as exc:
                    self._error_counts[job_id] += 1
                    logger.error("定时作业 %s 执行异常已隔离回退: %s", job_id, exc)
                    return "error"

            err_holder: list[BaseException] = []

            def _runner() -> None:
                try:
                    fn()
                except BaseException as exc:
                    err_holder.append(exc)

            worker = threading.Thread(target=_runner, daemon=True)
            worker.start()
            worker.join(timeout=self._job_timeout_seconds)
            if worker.is_alive():
                self._error_counts[job_id] += 1
                logger.error("定时作业 %s 执行超过 %.2fs 超时上限，已隔离回退。", job_id, self._job_timeout_seconds)
                return "timeout"
            if err_holder:
                self._error_counts[job_id] += 1
                logger.error("定时作业 %s 执行异常已隔离回退: %s", job_id, err_holder[0])
                return "error"
            return "ok"
        finally:
            lock.release()

    def trigger_now(self, job_id: str) -> str:
        if job_id not in self._callbacks:
            raise ValueError(f"未知调度作业: {job_id}")
        return self._safe_run(job_id)

    def start(self) -> None:
        for job_id in (JOB_PAPER_FETCH, JOB_ENRICH_METADATA):
            cron_expr = self._load_cron_from_db(job_id)
            trigger = validate_cron_expression(cron_expr)
            self._crons[job_id] = cron_expr
            self._scheduler.add_job(
                self._safe_run,
                trigger=trigger,
                args=[job_id],
                id=job_id,
                replace_existing=True,
                max_instances=1,
                coalesce=True,
                misfire_grace_time=self._misfire_grace_time,
            )
        if not self._scheduler.running:
            self._scheduler.start()

    def shutdown(self) -> None:
        if self._scheduler.running:
            self._scheduler.shutdown(wait=False)

    def reload_job_schedule(self, job_id: str, new_cron: str) -> str:
        if job_id not in _JOB_SETTING_MAP:
            raise ValueError(f"未知调度作业: {job_id}")
        cleaned = new_cron.strip() if isinstance(new_cron, str) else ""
        trigger = validate_cron_expression(cleaned)

        setting_key, _ = _JOB_SETTING_MAP[job_id]
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        with Session(self._engine) as session:
            row = session.get(SystemSetting, setting_key)
            if row is None:
                session.add(SystemSetting(config_key=setting_key, config_value=cleaned, updated_at=now))
            else:
                row.config_value = cleaned
                row.updated_at = now
            session.commit()

        if self._scheduler.get_job(job_id) is not None:
            self._scheduler.reschedule_job(job_id, trigger=trigger)
        self._crons[job_id] = cleaned
        return cleaned

    def get_jobs_status(self) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for job_id in (JOB_PAPER_FETCH, JOB_ENRICH_METADATA):
            job = self._scheduler.get_job(job_id)
            next_run = getattr(job, "next_run_time", None) if job is not None else None
            result.append(
                {
                    "job_id": job_id,
                    "cron": self._crons[job_id],
                    "max_instances": job.max_instances if job is not None else 1,
                    "misfire_grace_time": job.misfire_grace_time if job is not None else self._misfire_grace_time,
                    "coalesce": job.coalesce if job is not None else True,
                    "next_run_time": next_run.isoformat() if next_run is not None else None,
                    "error_count": self._error_counts[job_id],
                    "skipped_concurrent_count": self._skipped_concurrent[job_id],
                }
            )
        return result
