from __future__ import annotations

import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
from pydantic import BaseModel, Field, ValidationError
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_fixed

from shared.normalizer import normalize_name
from shared.openlist_client import StorageAdapter, StorageError
from shared.schemas import CatalogJson, DatasetDTO


class CatalogLoadError(RuntimeError):
    pass


class CatalogCorruptError(CatalogLoadError):
    pass


class DatasetNotFoundError(LookupError):
    pass


class CatalogSnapshot(BaseModel):
    catalog: CatalogJson
    cached_at: str
    degraded_from_cache: bool = False
    degraded_reason: str = ""


class SearchMatchItem(BaseModel):
    dataset_id: int
    slug: str
    name: str
    matched_by: str
    file_size: int
    sha256: str
    domain: str
    pull_endpoint: str
    download_endpoint: str


class SearchResult(BaseModel):
    query: str
    exact_match: bool
    matches: list[SearchMatchItem] = Field(default_factory=list)
    degraded_from_cache: bool = False
    degraded_reason: str = ""


class DiffResult(BaseModel):
    already_present: list[str] = Field(default_factory=list)
    missing_locally: list[dict[str, Any]] = Field(default_factory=list)
    unknown_in_mirror: list[str] = Field(default_factory=list)
    duplicate_local_inputs: list[dict[str, Any]] = Field(default_factory=list)
    degraded_from_cache: bool = False
    degraded_reason: str = ""


class LabCatalogService:
    def __init__(
        self,
        storage: StorageAdapter,
        cache_path: Path,
        *,
        remote_catalog_path: str = "/ts_dataset_mirror/catalog.json",
        ttl_seconds: float = 60.0,
        retry_wait_seconds: float = 0.2,
    ) -> None:
        self._storage = storage
        self._cache_path = cache_path
        self._remote_catalog_path = remote_catalog_path
        self._ttl_seconds = ttl_seconds
        self._retry_wait_seconds = retry_wait_seconds
        self._cached_catalog: CatalogJson | None = None
        self._cached_monotonic: float = 0.0
        self._cached_at_iso: str = ""

    def _load_disk_cache(self) -> CatalogJson | None:
        if not self._cache_path.is_file():
            return None
        try:
            return CatalogJson.model_validate_json(self._cache_path.read_text(encoding="utf-8"))
        except (ValidationError, ValueError, OSError):
            return None

    def _existing_valid_cache(self) -> CatalogJson | None:
        if self._cached_catalog is not None:
            return self._cached_catalog
        disk = self._load_disk_cache()
        if disk is not None:
            self._cached_catalog = disk
            if not self._cached_at_iso:
                self._cached_at_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        return disk

    def get_catalog(self, force_refresh: bool = False) -> CatalogSnapshot:
        now_m = time.monotonic()
        if (
            not force_refresh
            and self._cached_catalog is not None
            and (now_m - self._cached_monotonic) < self._ttl_seconds
        ):
            return CatalogSnapshot(
                catalog=self._cached_catalog,
                cached_at=self._cached_at_iso,
                degraded_from_cache=False,
            )

        self._cache_path.parent.mkdir(parents=True, exist_ok=True)
        part_path = self._cache_path.with_name(f"{self._cache_path.name}.part")
        retrying = Retrying(
            stop=stop_after_attempt(3),
            wait=wait_fixed(self._retry_wait_seconds),
            retry=retry_if_exception_type((TimeoutError, httpx.TimeoutException)),
            reraise=True,
        )
        try:
            for attempt in retrying:
                with attempt:
                    self._storage.download_to(self._remote_catalog_path, part_path)
        except (TimeoutError, httpx.TimeoutException) as exc:
            if part_path.exists():
                part_path.unlink()
            fallback = self._existing_valid_cache()
            if fallback is not None:
                return CatalogSnapshot(
                    catalog=fallback,
                    cached_at=self._cached_at_iso,
                    degraded_from_cache=True,
                    degraded_reason=f"远端 catalog.json 刷新超时，已回退使用上一份有效只读缓存（{exc}）。",
                )
            raise TimeoutError(f"冷启动拉取 catalog.json 超时（重试 3 次失败）: {exc}") from exc
        except StorageError as exc:
            if part_path.exists():
                part_path.unlink()
            raise CatalogLoadError(f"从 OpenList 获取 catalog.json 失败: {exc}") from exc

        try:
            raw_text = part_path.read_text(encoding="utf-8")
            parsed = CatalogJson.model_validate_json(raw_text)
        except (ValidationError, ValueError, UnicodeDecodeError) as exc:
            if part_path.exists():
                part_path.unlink()
            raise CatalogCorruptError(f"远端 catalog.json 格式损坏或缺少必填字段，拒绝覆盖有效缓存: {exc}") from exc

        os.replace(part_path, self._cache_path)
        self._cached_catalog = parsed
        self._cached_monotonic = time.monotonic()
        self._cached_at_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        return CatalogSnapshot(
            catalog=parsed,
            cached_at=self._cached_at_iso,
            degraded_from_cache=False,
        )

    def list_datasets(
        self,
        *,
        status: str = "downloaded",
        force_refresh: bool = False,
    ) -> tuple[CatalogSnapshot, list[DatasetDTO]]:
        snap = self.get_catalog(force_refresh=force_refresh)
        if status == "all":
            return snap, list(snap.catalog.datasets)
        return snap, [d for d in snap.catalog.datasets if d.status == status]

    def resolve_dataset(self, name_or_id: str, *, force_refresh: bool = False) -> DatasetDTO:
        snap = self.get_catalog(force_refresh=force_refresh)
        raw = name_or_id.strip()
        if not raw:
            raise DatasetNotFoundError("数据集查询标识不能为空")

        if raw.isdigit():
            target_id = int(raw)
            for ds in snap.catalog.datasets:
                if ds.dataset_id == target_id:
                    return ds

        raw_low = raw.lower()
        norm = normalize_name(raw)
        for ds in snap.catalog.datasets:
            if ds.slug.lower() == raw_low or ds.name.lower() == raw_low:
                return ds
        for ds in snap.catalog.datasets:
            ds_norm = ds.normalized_name or normalize_name(ds.name)
            al_norms = [na or normalize_name(a) for a, na in zip(ds.aliases, ds.normalized_aliases)] if ds.normalized_aliases else [normalize_name(a) for a in ds.aliases]
            if norm and (norm == ds_norm or norm in al_norms):
                return ds
        raise DatasetNotFoundError(f"镜像站权威清单中未找到数据集: {name_or_id}")

    def search(
        self,
        query: str,
        *,
        domain: str | None = None,
        exact_first: bool = True,
        force_refresh: bool = False,
    ) -> SearchResult:
        snap, items = self.list_datasets(status="downloaded", force_refresh=force_refresh)
        q_clean = query.strip()
        dom_clean = (domain or "").strip()
        if not q_clean and not dom_clean:
            return SearchResult(
                query=query,
                exact_match=False,
                matches=[],
                degraded_from_cache=snap.degraded_from_cache,
                degraded_reason=snap.degraded_reason,
            )

        q_low = q_clean.lower()
        q_norm = normalize_name(q_clean)
        exact_hits: list[tuple[int, SearchMatchItem]] = []
        fuzzy_hits: list[SearchMatchItem] = []

        for ds in items:
            if dom_clean and ds.domain != dom_clean:
                continue
            if not q_clean:
                fuzzy_hits.append(self._to_match(ds, "domain"))
                continue

            ds_norm = ds.normalized_name or normalize_name(ds.name)
            alias_lows = [a.lower() for a in ds.aliases]
            alias_norms = ds.normalized_aliases or [normalize_name(a) for a in ds.aliases]

            if q_low == ds.name.lower() or q_low == ds.slug.lower():
                exact_hits.append((0, self._to_match(ds, "normalized_name")))
            elif q_low in alias_lows or (bool(q_norm) and q_norm in alias_norms and q_low != ds.name.lower()):
                exact_hits.append((1, self._to_match(ds, "normalized_alias")))
            elif bool(q_norm) and q_norm == ds_norm:
                exact_hits.append((0, self._to_match(ds, "normalized_name")))
            elif (
                q_low in ds.name.lower()
                or q_low in ds.domain.lower()
                or q_low in ds.summary.lower()
                or any(q_low in al for al in alias_lows)
                or (bool(q_norm) and (q_norm in ds_norm or any(q_norm in an for an in alias_norms)))
            ):
                fuzzy_hits.append(self._to_match(ds, "fuzzy"))

        exact_hits.sort(key=lambda pair: pair[0])
        ordered_exact = [item for _, item in exact_hits]
        if exact_first and ordered_exact:
            matches = ordered_exact + fuzzy_hits
        else:
            matches = ordered_exact + fuzzy_hits

        return SearchResult(
            query=query,
            exact_match=len(ordered_exact) > 0,
            matches=matches,
            degraded_from_cache=snap.degraded_from_cache,
            degraded_reason=snap.degraded_reason,
        )

    def diff_local(self, local_names: list[str], *, force_refresh: bool = False) -> DiffResult:
        snap, downloaded = self.list_datasets(status="downloaded", force_refresh=force_refresh)

        key_to_ds: dict[str, DatasetDTO] = {}
        for ds in downloaded:
            for k in (
                ds.normalized_name or normalize_name(ds.name),
                normalize_name(ds.slug),
                *(ds.normalized_aliases or [normalize_name(a) for a in ds.aliases]),
            ):
                if k:
                    key_to_ds[k] = ds

        matched_inputs_by_id: dict[int, list[str]] = {}
        matched_ds_by_id: dict[int, DatasetDTO] = {}
        unknown: list[str] = []

        for raw in local_names:
            cleaned = raw.strip()
            if not cleaned:
                continue
            norm = normalize_name(cleaned)
            hit = key_to_ds.get(norm)
            if hit is None:
                unknown.append(cleaned)
            else:
                matched_ds_by_id[hit.dataset_id] = hit
                matched_inputs_by_id.setdefault(hit.dataset_id, []).append(cleaned)

        already_present: list[str] = []
        duplicate_inputs: list[dict[str, Any]] = []
        for ds_id, ds in matched_ds_by_id.items():
            already_present.append(ds.name)
            inputs = matched_inputs_by_id[ds_id]
            if len(inputs) > 1:
                duplicate_inputs.append({"canonical_name": ds.name, "dataset_id": ds_id, "inputs": inputs})

        missing = [
            {
                "dataset_id": ds.dataset_id,
                "slug": ds.slug,
                "name": ds.name,
                "file_size": ds.file_size,
                "domain": ds.domain,
            }
            for ds in downloaded
            if ds.dataset_id not in matched_ds_by_id
        ]

        return DiffResult(
            already_present=already_present,
            missing_locally=missing,
            unknown_in_mirror=unknown,
            duplicate_local_inputs=duplicate_inputs,
            degraded_from_cache=snap.degraded_from_cache,
            degraded_reason=snap.degraded_reason,
        )

    @staticmethod
    def _to_match(ds: DatasetDTO, matched_by: str) -> SearchMatchItem:
        return SearchMatchItem(
            dataset_id=ds.dataset_id,
            slug=ds.slug,
            name=ds.name,
            matched_by=matched_by,
            file_size=ds.file_size,
            sha256=ds.sha256,
            domain=ds.domain,
            pull_endpoint=f"/api/datasets/{ds.slug}/pull",
            download_endpoint=f"/api/datasets/{ds.slug}/download",
        )
