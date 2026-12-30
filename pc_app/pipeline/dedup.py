from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field
from sqlmodel import Session, select

from pc_app.db import BatchJob, Dataset, DatasetAlias, Paper, PaperDataset
from pc_app.pipeline.doc_sync import render_local_docs
from shared.normalizer import normalize_name, to_slug
from shared.schemas import PaperDatasetExtractionResult

_ACTIVE_BATCH_STATUSES = ("planning", "running", "paused_cleanup")


class DedupCandidateDetail(BaseModel):
    name: str
    dedup_status: Literal["inserted_pending", "skipped_existing", "skipped_invalid"]
    dataset_id: int | None = None
    existing_dataset_id: int | None = None
    conflict_note: str = ""


class DedupBatchOutcome(BaseModel):
    paper_id: str
    inserted_dataset_ids: list[int] = Field(default_factory=list)
    skipped_existing_names: list[str] = Field(default_factory=list)
    details: list[DedupCandidateDetail] = Field(default_factory=list)
    conflicts: list[str] = Field(default_factory=list)
    pending_total: int = 0
    should_trigger_batch: bool = False
    next_batch_dataset_ids: list[int] = Field(default_factory=list)


class FullDedupCheckResult(BaseModel):
    checked_datasets: int
    checked_aliases: int
    duplicate_groups: list[dict[str, Any]] = Field(default_factory=list)
    status: Literal["clean", "duplicates_found"]


def _unique_slug(raw_name: str, existing_slugs: set[str]) -> str:
    base = to_slug(raw_name)
    slug = base
    suffix = 2
    while slug in existing_slugs:
        slug = f"{base[:120]}-{suffix}"
        suffix += 1
    existing_slugs.add(slug)
    return slug


def filter_and_register_candidates(
    extraction: PaperDatasetExtractionResult,
    session: Session,
    local_docs_dir: Path | None = None,
    *,
    batch_threshold: int = 5,
) -> DedupBatchOutcome:
    existing_datasets = list(session.exec(select(Dataset)).all())
    existing_aliases = list(session.exec(select(DatasetAlias)).all())

    by_id: dict[int, Dataset] = {d.dataset_id: d for d in existing_datasets if d.dataset_id is not None}
    key_to_ds_id: dict[str, int] = {}
    existing_slugs: set[str] = set()
    used_alias_keys: set[str] = set()

    for ds in existing_datasets:
        assert ds.dataset_id is not None
        existing_slugs.add(ds.slug)
        key_to_ds_id[ds.normalized_name] = ds.dataset_id
        computed = normalize_name(ds.name)
        if computed:
            key_to_ds_id.setdefault(computed, ds.dataset_id)

    for al in existing_aliases:
        used_alias_keys.add(al.normalized_alias)
        key_to_ds_id.setdefault(al.normalized_alias, al.dataset_id)

    paper_exists = session.get(Paper, extraction.paper_id) is not None
    existing_links: set[tuple[str, int]] = set()
    if paper_exists:
        for lnk in session.exec(select(PaperDataset).where(PaperDataset.paper_id == extraction.paper_id)).all():
            existing_links.add((lnk.paper_id, lnk.dataset_id))

    inserted_ids: list[int] = []
    skipped_names: list[str] = []
    details: list[DedupCandidateDetail] = []
    conflicts: list[str] = []

    try:
        for item in extraction.datasets:
            norm_name = normalize_name(item.name)
            if not norm_name:
                details.append(DedupCandidateDetail(name=item.name, dedup_status="skipped_invalid"))
                continue

            cleaned_aliases: list[tuple[str, str]] = []
            seen_local_alias_keys: set[str] = set()
            for raw_alias in item.aliases:
                alias_str = raw_alias.strip()
                norm_alias = normalize_name(alias_str)
                if norm_alias and norm_alias not in seen_local_alias_keys:
                    seen_local_alias_keys.add(norm_alias)
                    cleaned_aliases.append((alias_str, norm_alias))

            # 确定性代码去重：主名称与任意别名任一命中即判存在
            matched_id = key_to_ds_id.get(norm_name)
            if matched_id is None:
                for _, norm_alias in cleaned_aliases:
                    if norm_alias in key_to_ds_id:
                        matched_id = key_to_ds_id[norm_alias]
                        break

            if matched_id is not None:
                skipped_names.append(item.name)
                existing_ds = by_id[matched_id]
                conflict_note = ""
                if (
                    item.access_url
                    and existing_ds.access_url
                    and item.access_url.strip() != existing_ds.access_url.strip()
                ):
                    conflict_note = (
                        f"候选 {item.name} 命中已有主干 {existing_ds.name}(id={matched_id})，"
                        f"但 URL 冲突（已有 {existing_ds.access_url} vs 候选 {item.access_url}），已保留主干记录待人工确认"
                    )
                elif (
                    item.acquisition_type != "manual_or_unknown"
                    and existing_ds.acquisition_type != "manual_or_unknown"
                    and item.acquisition_type != existing_ds.acquisition_type
                ):
                    conflict_note = (
                        f"候选 {item.name} 命中已有主干 {existing_ds.name}(id={matched_id})，"
                        f"但获取分支冲突（已有 {existing_ds.acquisition_type} vs 候选 {item.acquisition_type}），已保留主干记录待人工确认"
                    )
                if conflict_note:
                    conflicts.append(conflict_note)

                if paper_exists and (extraction.paper_id, matched_id) not in existing_links:
                    session.add(
                        PaperDataset(
                            paper_id=extraction.paper_id,
                            dataset_id=matched_id,
                            evidence=item.evidence[:2048],
                        )
                    )
                    existing_links.add((extraction.paper_id, matched_id))

                details.append(
                    DedupCandidateDetail(
                        name=item.name,
                        dedup_status="skipped_existing",
                        existing_dataset_id=matched_id,
                        conflict_note=conflict_note,
                    )
                )
                continue

            # 不存在 → 注册至主干表 + 别名表 + 论文关联表
            slug = _unique_slug(item.name, existing_slugs)
            new_ds = Dataset(
                slug=slug,
                name=item.name.strip(),
                normalized_name=norm_name,
                acquisition_type=item.acquisition_type,
                access_url=item.access_url,
                access_method=item.access_method,
                status="pending",
            )
            session.add(new_ds)
            session.flush()
            assert new_ds.dataset_id is not None
            ds_id = new_ds.dataset_id

            by_id[ds_id] = new_ds
            key_to_ds_id[norm_name] = ds_id
            inserted_ids.append(ds_id)

            # 写入主名称与非冲突别名索引
            alias_pairs = [(new_ds.name, norm_name), *cleaned_aliases]
            for alias_text, norm_alias in alias_pairs:
                if norm_alias not in used_alias_keys:
                    session.add(DatasetAlias(dataset_id=ds_id, alias_name=alias_text, normalized_alias=norm_alias))
                    used_alias_keys.add(norm_alias)
                    key_to_ds_id[norm_alias] = ds_id

            if paper_exists and (extraction.paper_id, ds_id) not in existing_links:
                session.add(
                    PaperDataset(
                        paper_id=extraction.paper_id,
                        dataset_id=ds_id,
                        evidence=item.evidence[:2048],
                    )
                )
                existing_links.add((extraction.paper_id, ds_id))

            details.append(
                DedupCandidateDetail(
                    name=new_ds.name,
                    dedup_status="inserted_pending",
                    dataset_id=ds_id,
                )
            )

        session.commit()
    except Exception:
        session.rollback()
        raise

    if local_docs_dir is not None and inserted_ids:
        render_local_docs(session, local_docs_dir)

    pending_rows = list(
        session.exec(select(Dataset).where(Dataset.status == "pending").order_by(Dataset.dataset_id)).all()
    )
    pending_total = len(pending_rows)
    active_batch = session.exec(
        select(BatchJob).where(BatchJob.status.in_(_ACTIVE_BATCH_STATUSES))  # type: ignore[attr-defined]
    ).first()
    should_trigger = pending_total >= batch_threshold and active_batch is None
    next_ids = [d.dataset_id for d in pending_rows[:batch_threshold] if d.dataset_id is not None] if should_trigger else []

    return DedupBatchOutcome(
        paper_id=extraction.paper_id,
        inserted_dataset_ids=inserted_ids,
        skipped_existing_names=skipped_names,
        details=details,
        conflicts=conflicts,
        pending_total=pending_total,
        should_trigger_batch=should_trigger,
        next_batch_dataset_ids=next_ids,
    )


def run_full_dedup_check(session: Session) -> FullDedupCheckResult:
    datasets = list(session.exec(select(Dataset).order_by(Dataset.dataset_id)).all())
    aliases = list(session.exec(select(DatasetAlias)).all())

    buckets: dict[str, set[int]] = {}
    names_by_id: dict[int, str] = {}
    for ds in datasets:
        assert ds.dataset_id is not None
        names_by_id[ds.dataset_id] = ds.name
        key = normalize_name(ds.name)
        if key:
            buckets.setdefault(key, set()).add(ds.dataset_id)

    for al in aliases:
        key = normalize_name(al.alias_name)
        if key:
            buckets.setdefault(key, set()).add(al.dataset_id)

    duplicate_groups = [
        {
            "normalized_key": key,
            "dataset_ids": sorted(ds_ids),
            "dataset_names": [names_by_id.get(i, str(i)) for i in sorted(ds_ids)],
        }
        for key, ds_ids in sorted(buckets.items())
        if len(ds_ids) > 1
    ]
    return FullDedupCheckResult(
        checked_datasets=len(datasets),
        checked_aliases=len(aliases),
        duplicate_groups=duplicate_groups,
        status="duplicates_found" if duplicate_groups else "clean",
    )
