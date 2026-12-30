from __future__ import annotations

import hashlib
import os
import time
from pathlib import Path, PurePosixPath

import httpx
from pydantic import BaseModel
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_fixed

from shared.openlist_client import StorageAdapter, StorageError
from shared.schemas import DatasetDTO

_HTML_PREFIXES = (b"<!doctype html", b"<html", b"<head", b"<body")


class PullValidationError(ValueError):
    pass


class PullNotReadyError(RuntimeError):
    pass


class PullConflictError(RuntimeError):
    pass


class PullIntegrityError(RuntimeError):
    pass


class PullTimeoutError(TimeoutError):
    pass


class PullResult(BaseModel):
    dataset_id: int
    name: str
    saved_path: str
    file_size: int
    sha256_verified: bool
    skipped_already_valid: bool
    elapsed_seconds: float


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


class LabPullService:
    def __init__(self, storage: StorageAdapter, *, retry_wait_seconds: float = 0.2) -> None:
        self._storage = storage
        self._retry_wait_seconds = retry_wait_seconds

    def pull_to_local(
        self,
        dataset: DatasetDTO,
        target_dir: Path,
        *,
        overwrite: bool = False,
        verify_sha256: bool = True,
    ) -> PullResult:
        t0 = time.monotonic()
        if not str(target_dir).strip():
            raise PullValidationError("target_dir 不能为空")
        if dataset.status != "downloaded" or not dataset.mirror_path.strip():
            raise PullNotReadyError(f"数据集 '{dataset.name}' 当前状态为 '{dataset.status}'，尚未归档至百度网盘 SVIP。")

        filename = PurePosixPath(dataset.mirror_path).name
        if not filename:
            raise PullIntegrityError(f"数据集 '{dataset.name}' 的 mirror_path 缺少有效文件名: {dataset.mirror_path}")

        final_path = target_dir / filename
        if final_path.is_file() and not overwrite:
            existing_size = final_path.stat().st_size
            size_ok = (dataset.file_size <= 0) or (existing_size == dataset.file_size)
            sha_ok = (not verify_sha256) or (not dataset.sha256) or (_file_sha256(final_path) == dataset.sha256)
            if size_ok and sha_ok:
                return PullResult(
                    dataset_id=dataset.dataset_id,
                    name=dataset.name,
                    saved_path=str(final_path),
                    file_size=existing_size,
                    sha256_verified=bool(verify_sha256 and dataset.sha256),
                    skipped_already_valid=True,
                    elapsed_seconds=round(time.monotonic() - t0, 4),
                )
            raise PullConflictError(
                f"目标路径 {final_path} 已存在内容不同的同名文件；如需覆盖请传入 overwrite=true。"
            )

        target_dir.mkdir(parents=True, exist_ok=True)
        part_path = target_dir / f"{filename}.part"
        retrying = Retrying(
            stop=stop_after_attempt(3),
            wait=wait_fixed(self._retry_wait_seconds),
            retry=retry_if_exception_type((TimeoutError, httpx.TimeoutException)),
            reraise=True,
        )
        try:
            for attempt in retrying:
                with attempt:
                    if part_path.exists():
                        part_path.unlink()
                    self._storage.download_to(dataset.mirror_path, part_path)
        except (TimeoutError, httpx.TimeoutException) as exc:
            if part_path.exists():
                part_path.unlink()
            raise PullTimeoutError(f"SVIP 拉取数据集 '{dataset.name}' 流式传输超时（重试 3 次失败）: {exc}") from exc
        except StorageError as exc:
            if part_path.exists():
                part_path.unlink()
            raise PullIntegrityError(f"OpenList 下载数据集 '{dataset.name}' 失败: {exc}") from exc

        try:
            if not part_path.is_file() or part_path.stat().st_size == 0:
                raise PullIntegrityError(f"下载的数据集 '{dataset.name}' 为空文件，已清理残片。")

            with part_path.open("rb") as fh:
                head = fh.read(512).lstrip().lower()
            if any(head.startswith(prefix) for prefix in _HTML_PREFIXES):
                raise PullIntegrityError(f"OpenList 返回疑似 HTML 错误页而非真实数据集文件，已清理残片。")

            actual_size = part_path.stat().st_size
            if dataset.file_size > 0 and actual_size != dataset.file_size:
                raise PullIntegrityError(
                    f"文件体积校验矛盾：权威清单预期 {dataset.file_size} B，实测 {actual_size} B，已清理残片。"
                )

            sha_verified = False
            if verify_sha256 and dataset.sha256:
                actual_sha = _file_sha256(part_path)
                if actual_sha.lower() != dataset.sha256.lower():
                    raise PullIntegrityError(
                        f"SHA256 校验和不匹配：权威预期 {dataset.sha256}，实测 {actual_sha}，疑似传输损坏或篡改，已清理残片。"
                    )
                sha_verified = True

            os.replace(part_path, final_path)
            return PullResult(
                dataset_id=dataset.dataset_id,
                name=dataset.name,
                saved_path=str(final_path),
                file_size=actual_size,
                sha256_verified=sha_verified,
                skipped_already_valid=False,
                elapsed_seconds=round(time.monotonic() - t0, 4),
            )
        except Exception:
            if part_path.exists():
                part_path.unlink()
            raise
