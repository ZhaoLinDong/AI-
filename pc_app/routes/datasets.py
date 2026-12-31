from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import httpx
from fastapi import APIRouter, BackgroundTasks, Query, Request, Response
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi_problem.error import Problem
from pydantic import BaseModel, Field, model_validator
from sqlmodel import Session, select

from pc_app.db import Dataset, DatasetAlias, FailureLog, Paper, PaperDataset
from pc_app.pipeline.dedup import run_full_dedup_check
from pc_app.pipeline.doc_sync import (
    DocSyncPublishError,
    delete_dataset_safely,
    render_and_publish,
    render_local_docs,
)
from pc_app.pipeline.enricher import enrich_pending_datasets
from pc_app.routes.batches import enqueue_single_dataset_batch
from shared.errors import (
    DuplicateDatasetProblem,
    OpenListGatewayProblem,
    ResourceNotFoundProblem,
    UpstreamTimeoutProblem,
    ValidationProblem,
)
from shared.normalizer import normalize_name, to_slug
from shared.openlist_client import StorageError
from shared.schemas import AcquisitionType, DatasetDTO, PaperRefDTO

router = APIRouter(prefix="/api/datasets", tags=["datasets"])
enrich_router = APIRouter(prefix="/api/enrich", tags=["enrich"])


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class DedupCheckRequest(BaseModel):
    dry_run: bool = True


class EnrichTriggerRequest(BaseModel):
    dataset_id: int | None = None
    limit: int = Field(default=10, ge=1, le=50)


class DatasetCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)
    aliases: list[str] = Field(default_factory=list)
    acquisition_type: AcquisitionType
    access_url: str = Field(default="", max_length=1024)
    access_method: str = Field(..., min_length=1, max_length=512)
    domain: str = Field(default="待补全", max_length=64)
    summary: str = Field(default="", max_length=2048)

    @model_validator(mode="after")
    def validate_fields(self) -> DatasetCreateRequest:
        if not self.name.strip():
            raise ValueError("数据集名称不能为空白")
        if self.acquisition_type == "direct_download" and not self.access_url.strip():
            raise ValueError("direct_download 类型必须提供非空 access_url")
        return self


class DatasetFromUrlRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)
    source_url: str = Field(..., min_length=1, max_length=1024)
    acquisition_type: Literal["direct_download", "code_build"] = "direct_download"
    aliases: list[str] = Field(default_factory=list)
    access_method: str = Field(default="", max_length=512)
    run_immediately: bool = False

    @model_validator(mode="after")
    def validate_fields(self) -> DatasetFromUrlRequest:
        if not self.name.strip():
            raise ValueError("数据集名称不能为空白")
        if not self.source_url.strip():
            raise ValueError("source_url 不能为空")
        return self


class DatasetUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=128)
    aliases: list[str] | None = None
    acquisition_type: AcquisitionType | None = None
    access_url: str | None = Field(default=None, max_length=1024)
    access_method: str | None = Field(default=None, min_length=1, max_length=512)
    domain: str | None = Field(default=None, max_length=64)
    summary: str | None = Field(default=None, max_length=2048)


def build_dataset_dto(session: Session, ds: Dataset) -> DatasetDTO:
    assert ds.dataset_id is not None
    alias_rows = list(session.exec(select(DatasetAlias).where(DatasetAlias.dataset_id == ds.dataset_id)).all())
    link_rows = list(session.exec(select(PaperDataset).where(PaperDataset.dataset_id == ds.dataset_id)).all())
    papers: list[PaperRefDTO] = []
    for lnk in link_rows:
        p = session.get(Paper, lnk.paper_id)
        if p is not None:
            papers.append(PaperRefDTO(paper_id=p.paper_id, title=p.title, venue=p.venue, year=p.year))
    return DatasetDTO(
        dataset_id=ds.dataset_id,
        slug=ds.slug,
        name=ds.name,
        aliases=[a.alias_name for a in alias_rows],
        normalized_name=ds.normalized_name,
        normalized_aliases=[a.normalized_alias for a in alias_rows],
        acquisition_type=ds.acquisition_type,  # type: ignore[arg-type]
        access_url=ds.access_url,
        access_method=ds.access_method,
        status=ds.status,  # type: ignore[arg-type]
        mirror_path=ds.mirror_path,
        downloaded_at=ds.downloaded_at.strftime("%Y-%m-%d %H:%M:%S"),
        file_size=ds.file_size,
        sha256=ds.sha256,
        domain=ds.domain,
        summary=ds.summary,
        source_papers=papers,
        updated_at=ds.updated_at.strftime("%Y-%m-%d %H:%M:%S"),
    )


def _find_duplicate_dataset(
    session: Session,
    name: str,
    aliases: list[str],
    *,
    exclude_dataset_id: int | None = None,
) -> Dataset | None:
    keys: set[str] = set()
    norm_main = normalize_name(name)
    if norm_main:
        keys.add(norm_main)
    for al in aliases:
        norm_al = normalize_name(al)
        if norm_al:
            keys.add(norm_al)

    for key in keys:
        hit_ds = session.exec(select(Dataset).where(Dataset.normalized_name == key)).first()
        if hit_ds is not None and hit_ds.dataset_id != exclude_dataset_id:
            return hit_ds
        hit_al = session.exec(select(DatasetAlias).where(DatasetAlias.normalized_alias == key)).first()
        if hit_al is not None and hit_al.dataset_id != exclude_dataset_id:
            owner = session.get(Dataset, hit_al.dataset_id)
            if owner is not None:
                return owner
    return None


def _sync_after_mutation(session: Session, request: Request) -> None:
    docs_dir: Path = request.app.state.workspace_dir / "docs"
    storage = getattr(request.app.state, "storage", None)
    remote_root = getattr(request.app.state, "openlist_root", "/ts_dataset_mirror")
    try:
        if storage is not None:
            render_and_publish(session, storage, docs_dir, remote_root=remote_root)
        else:
            render_local_docs(session, docs_dir)
    except (TimeoutError, httpx.TimeoutException) as exc:
        raise UpstreamTimeoutProblem(detail=f"同步百度网盘清单超时: {exc}", retryable=True) from exc
    except (StorageError, DocSyncPublishError) as exc:
        raise OpenListGatewayProblem(detail=f"OpenList 网盘同步失败: {exc}") from exc


def query_datasets(
    session: Session,
    *,
    q: str = "",
    status: str | None = None,
    domain: str | None = None,
    branch: str | None = None,
    sort: str = "updated_desc",
    page: int = 1,
    page_size: int = 20,
) -> tuple[list[DatasetDTO], int]:
    stmt = select(Dataset)
    if status:
        stmt = stmt.where(Dataset.status == status)
    if domain:
        stmt = stmt.where(Dataset.domain == domain)
    if branch:
        stmt = stmt.where(Dataset.acquisition_type == branch)

    rows = list(session.exec(stmt).all())
    dtos = [build_dataset_dto(session, r) for r in rows]

    q_clean = q.strip()
    if q_clean:
        q_low = q_clean.lower()
        q_norm = normalize_name(q_clean)
        filtered: list[DatasetDTO] = []
        for dto in dtos:
            matched = (
                q_low in dto.name.lower()
                or q_low in dto.domain.lower()
                or q_low in dto.summary.lower()
                or any(q_low in a.lower() for a in dto.aliases)
                or (
                    bool(q_norm)
                    and (
                        q_norm in dto.normalized_name
                        or any(q_norm in na for na in dto.normalized_aliases)
                    )
                )
            )
            if matched:
                filtered.append(dto)
        dtos = filtered

    if sort == "name_asc":
        dtos.sort(key=lambda d: d.name.lower())
    elif sort == "size_desc":
        dtos.sort(key=lambda d: d.file_size, reverse=True)
    else:
        dtos.sort(key=lambda d: (d.updated_at, d.dataset_id), reverse=True)

    total = len(dtos)
    offset = (page - 1) * page_size
    return dtos[offset : offset + page_size], total


def _insert_aliases(session: Session, dataset_id: int, norm_main: str, aliases: list[str]) -> None:
    seen: set[str] = set()
    for raw_al in aliases:
        clean_al = raw_al.strip()
        norm_al = normalize_name(clean_al)
        if not clean_al or not norm_al or norm_al in seen:
            continue
        seen.add(norm_al)
        session.add(DatasetAlias(dataset_id=dataset_id, alias_name=clean_al[:128], normalized_alias=norm_al[:128]))


def _unique_slug(session: Session, name: str) -> str:
    base = to_slug(name)
    candidate = base
    suffix = 2
    while session.exec(select(Dataset).where(Dataset.slug == candidate)).first() is not None:
        candidate = f"{base[:120]}_{suffix}"
        suffix += 1
    return candidate


@router.get("")
def list_datasets_endpoint(
    request: Request,
    q: str = Query(default=""),
    status: str | None = Query(default=None),
    domain: str | None = Query(default=None),
    branch: str | None = Query(default=None),
    sort: str = Query(default="updated_desc"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
) -> dict[str, Any]:
    with Session(request.app.state.engine) as session:
        items, total = query_datasets(
            session, q=q, status=status, domain=domain, branch=branch, sort=sort, page=page, page_size=page_size
        )
    return {
        "items": [d.model_dump() for d in items],
        "total": total,
        "page": page,
        "page_size": page_size,
    }


@router.get("/{dataset_id}")
def get_dataset_endpoint(dataset_id: int, request: Request) -> dict[str, Any]:
    with Session(request.app.state.engine) as session:
        ds = session.get(Dataset, dataset_id)
        if ds is None:
            raise ResourceNotFoundProblem(detail=f"数据集不存在: dataset_id={dataset_id}")
        return build_dataset_dto(session, ds).model_dump()


@router.post("", status_code=201)
def create_dataset_endpoint(payload: DatasetCreateRequest, request: Request) -> dict[str, Any]:
    norm_name = normalize_name(payload.name)
    if not norm_name:
        raise ValidationProblem(detail="数据集名称缺少有效字符")

    with Session(request.app.state.engine) as session:
        dup = _find_duplicate_dataset(session, payload.name, payload.aliases)
        if dup is not None:
            raise DuplicateDatasetProblem(
                detail=f"数据集 '{payload.name}' 与已有主干 '{dup.name}' (ID={dup.dataset_id}) 存在归一化重名/别名冲突。",
                existing_dataset_id=dup.dataset_id,
                existing_name=dup.name,
                existing_slug=dup.slug,
                requires_confirmation=True,
            )

        ds = Dataset(
            slug=_unique_slug(session, payload.name),
            name=payload.name.strip(),
            normalized_name=norm_name,
            acquisition_type=payload.acquisition_type,
            access_url=payload.access_url.strip(),
            access_method=payload.access_method.strip(),
            status="pending",
            domain=payload.domain.strip() or "待补全",
            summary=payload.summary.strip(),
        )
        session.add(ds)
        session.flush()
        assert ds.dataset_id is not None
        _insert_aliases(session, ds.dataset_id, norm_name, payload.aliases)
        session.commit()
        session.refresh(ds)

        _sync_after_mutation(session, request)
        return build_dataset_dto(session, ds).model_dump()


@router.post("/from-url")
def create_dataset_from_url_endpoint(
    payload: DatasetFromUrlRequest,
    background_tasks: BackgroundTasks,
    request: Request,
) -> JSONResponse:
    norm_name = normalize_name(payload.name)
    if not norm_name:
        raise ValidationProblem(detail="数据集名称缺少有效字符")

    with Session(request.app.state.engine) as session:
        dup = _find_duplicate_dataset(session, payload.name, payload.aliases)
        if dup is not None:
            raise DuplicateDatasetProblem(
                detail=f"数据集 '{payload.name}' 与已有主干 '{dup.name}' (ID={dup.dataset_id}) 存在冲突。",
                existing_dataset_id=dup.dataset_id,
                existing_name=dup.name,
                existing_slug=dup.slug,
                requires_confirmation=True,
            )

        method = payload.access_method.strip() or (
            "Git 仓库代码构建" if payload.acquisition_type == "code_build" else "按链接直接下载"
        )
        ds = Dataset(
            slug=_unique_slug(session, payload.name),
            name=payload.name.strip(),
            normalized_name=norm_name,
            acquisition_type=payload.acquisition_type,
            access_url=payload.source_url.strip(),
            access_method=method,
            status="pending",
        )
        session.add(ds)
        session.flush()
        assert ds.dataset_id is not None
        _insert_aliases(session, ds.dataset_id, norm_name, payload.aliases)
        session.commit()
        session.refresh(ds)

        _sync_after_mutation(session, request)
        dto = build_dataset_dto(session, ds)
        batch_id: str | None = None
        if payload.run_immediately:
            batch_id = enqueue_single_dataset_batch(session, background_tasks, request, ds.dataset_id)

    if payload.run_immediately:
        return JSONResponse(
            status_code=202,
            content={**dto.model_dump(), "queued_immediately": True, "batch_id": batch_id},
        )
    return JSONResponse(status_code=201, content=dto.model_dump())


@router.put("/{dataset_id}")
def update_dataset_endpoint(
    dataset_id: int,
    payload: DatasetUpdateRequest,
    request: Request,
) -> dict[str, Any]:
    with Session(request.app.state.engine) as session:
        ds = session.get(Dataset, dataset_id)
        if ds is None:
            raise ResourceNotFoundProblem(detail=f"数据集不存在: dataset_id={dataset_id}")

        target_name = payload.name.strip() if payload.name is not None else ds.name
        target_aliases = payload.aliases if payload.aliases is not None else [
            a.alias_name for a in session.exec(select(DatasetAlias).where(DatasetAlias.dataset_id == dataset_id)).all()
        ]
        dup = _find_duplicate_dataset(session, target_name, target_aliases, exclude_dataset_id=dataset_id)
        if dup is not None:
            raise DuplicateDatasetProblem(
                detail=f"修改后的名称或别名与已有数据集 '{dup.name}' (ID={dup.dataset_id}) 冲突。",
                existing_dataset_id=dup.dataset_id,
                existing_name=dup.name,
                existing_slug=dup.slug,
                requires_confirmation=True,
            )

        norm_name = normalize_name(target_name)
        if not norm_name:
            raise ValidationProblem(detail="数据集名称缺少有效字符")

        final_acq_type = payload.acquisition_type if payload.acquisition_type is not None else ds.acquisition_type
        final_url = payload.access_url.strip() if payload.access_url is not None else ds.access_url
        if final_acq_type == "direct_download" and not final_url:
            raise ValidationProblem(
                detail="direct_download 类型必须提供非空 access_url，不可将直链清空。",
                errors=[{"loc": ["body", "access_url"], "msg": "access_url required for direct_download"}],
            )

        ds.name = target_name
        ds.normalized_name = norm_name
        if payload.acquisition_type is not None:
            ds.acquisition_type = payload.acquisition_type
        if payload.access_url is not None:
            ds.access_url = final_url
        if payload.access_method is not None:
            ds.access_method = payload.access_method.strip()
        if payload.domain is not None:
            ds.domain = payload.domain.strip() or "待补全"
        if payload.summary is not None:
            ds.summary = payload.summary.strip()
        ds.updated_at = _utcnow()

        if payload.aliases is not None:
            old_aliases = list(session.exec(select(DatasetAlias).where(DatasetAlias.dataset_id == dataset_id)).all())
            for old in old_aliases:
                session.delete(old)
            session.flush()
            _insert_aliases(session, dataset_id, norm_name, payload.aliases)

        session.commit()
        session.refresh(ds)
        _sync_after_mutation(session, request)
        return build_dataset_dto(session, ds).model_dump()


@router.post("/{dataset_id}/redownload", status_code=202)
def redownload_dataset_endpoint(
    dataset_id: int,
    background_tasks: BackgroundTasks,
    request: Request,
) -> dict[str, Any]:
    with Session(request.app.state.engine) as session:
        ds = session.get(Dataset, dataset_id)
        if ds is None:
            raise ResourceNotFoundProblem(detail=f"数据集不存在: dataset_id={dataset_id}")
        ds.status = "pending"
        ds.updated_at = _utcnow()
        unresolved = list(
            session.exec(
                select(FailureLog).where(FailureLog.dataset_id == dataset_id, FailureLog.resolved == False)  # noqa: E712
            ).all()
        )
        for log in unresolved:
            log.resolved = True
        session.commit()
        _sync_after_mutation(session, request)
        batch_id: str | None = None
        if ds.access_url.strip():
            batch_id = enqueue_single_dataset_batch(session, background_tasks, request, dataset_id)
        return {
            "dataset_id": dataset_id,
            "status": "pending",
            "resolved_failures": len(unresolved),
            "batch_id": batch_id,
        }


@router.delete("/{dataset_id}", status_code=204)
def delete_dataset_endpoint(dataset_id: int, request: Request) -> Response:
    docs_dir: Path = request.app.state.workspace_dir / "docs"
    storage = getattr(request.app.state, "storage", None)
    with Session(request.app.state.engine) as session:
        ds = session.get(Dataset, dataset_id)
        if ds is None:
            raise ResourceNotFoundProblem(detail=f"数据集不存在: dataset_id={dataset_id}")
        try:
            if storage is not None:
                delete_dataset_safely(
                    session,
                    storage,
                    dataset_id,
                    docs_dir,
                    remote_root=getattr(request.app.state, "openlist_root", "/ts_dataset_mirror"),
                )
            else:
                session.delete(ds)
                session.commit()
                render_local_docs(session, docs_dir)
        except (TimeoutError, httpx.TimeoutException) as exc:
            raise UpstreamTimeoutProblem(detail=f"删除数据集同步网盘超时: {exc}", retryable=True) from exc
        except (StorageError, DocSyncPublishError) as exc:
            raise OpenListGatewayProblem(detail=f"删除数据集同步 OpenList 失败: {exc}") from exc
    return Response(status_code=204)


@router.get("/{dataset_id}/download")
def download_dataset_endpoint(dataset_id: int, request: Request) -> Response:
    with Session(request.app.state.engine) as session:
        ds = session.get(Dataset, dataset_id)
        if ds is None:
            raise ResourceNotFoundProblem(detail=f"数据集不存在: dataset_id={dataset_id}")
        if ds.status != "downloaded" or not ds.mirror_path.strip():
            raise Problem(
                status=409,
                title="Dataset Not Downloaded",
                type_="urn:ts-mirror:problem:dataset-not-downloaded",
                detail=f"数据集 '{ds.name}' 当前状态为 '{ds.status}'，尚未上传至百度网盘 SVIP，无法下载。",
            )
        mirror_path = ds.mirror_path

    storage = getattr(request.app.state, "storage", None)
    if storage is None:
        raise OpenListGatewayProblem(detail="未配置本机 OpenList 存储适配器，无法获取 SVIP 直链。")
    try:
        meta = storage.get_meta(mirror_path)
    except (TimeoutError, httpx.TimeoutException) as exc:
        raise UpstreamTimeoutProblem(detail=f"获取 SVIP 直链超时: {exc}", retryable=True) from exc
    except StorageError as exc:
        raise OpenListGatewayProblem(detail=f"查询网盘文件元信息失败: {exc}") from exc

    if meta.raw_url:
        return RedirectResponse(url=meta.raw_url, status_code=302)
    raise OpenListGatewayProblem(detail=f"网盘文件 {mirror_path} 未返回可用下载直链。")


@router.post("/dedup-check")
def dedup_check_endpoint(
    request: Request,
    _payload: DedupCheckRequest | None = None,
) -> dict[str, Any]:
    with Session(request.app.state.engine) as session:
        report = run_full_dedup_check(session)
    return report.model_dump()


@enrich_router.post("/trigger")
def trigger_enrich_endpoint(
    request: Request,
    payload: EnrichTriggerRequest | None = None,
) -> dict[str, Any]:
    req = payload or EnrichTriggerRequest()
    ai_client = request.app.state.ai_client
    if ai_client is None:
        raise ValidationProblem(detail="未配置大模型客户端，无法执行领域与简介补全。")

    with Session(request.app.state.engine) as session:
        try:
            report = enrich_pending_datasets(
                session,
                storage=getattr(request.app.state, "storage", None),
                local_docs_dir=request.app.state.workspace_dir / "docs",
                ai_client=ai_client,
                search_client=getattr(request.app.state, "search_client", None),
                proxy_cfg=request.app.state.proxy_cfg,
                dataset_id=req.dataset_id,
                limit=req.limit,
                retry_wait_seconds=request.app.state.retry_wait_seconds,
                remote_root=getattr(request.app.state, "openlist_root", "/ts_dataset_mirror"),
            )
        except LookupError as exc:
            raise ResourceNotFoundProblem(detail=str(exc)) from exc
    pipeline_logs = getattr(request.app.state, "pipeline_logs", None)
    if pipeline_logs is not None:
        pipeline_logs.append(
            f"[{datetime.now().strftime('%H:%M:%S')}] [INFO] AI 联网补全完成：扫描 {report.scanned} 份，补全 {report.enriched} 份，跳过 {report.skipped} 份，失败 {report.failed} 份。"
        )
    return report.model_dump()
