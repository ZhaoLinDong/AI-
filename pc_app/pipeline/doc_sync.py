from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

from jinja2 import Environment, FileSystemLoader
from sqlmodel import Session, select
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_fixed

from pc_app.db import Dataset, DatasetAlias, FailureLog, Paper, PaperDataset
from shared.openlist_client import RemoteFileMeta, StorageAdapter, StorageError, StorageSizeConflictError
from shared.schemas import CatalogJson, DatasetDTO, PaperRefDTO

TEMPLATES_DIR = Path(__file__).resolve().parents[1] / "web" / "templates" / "docs"
_CTRL_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


class DocSyncConsistencyError(ValueError):
    pass


class DocSyncPublishError(RuntimeError):
    def __init__(self, message: str, *, pending_doc_sync: bool = False) -> None:
        self.pending_doc_sync = pending_doc_sync
        super().__init__(message)


@dataclass(frozen=True)
class RenderResult:
    manifest_path: Path
    downloads_path: Path
    failures_path: Path
    catalog_path: Path
    catalog: CatalogJson


@dataclass(frozen=True)
class SyncReport:
    uploaded_files: list[str]
    catalog_generated_at: str
    pending_doc_sync: bool = False


def _sanitize_md_cell(value: object) -> str:
    text = _CTRL_CHARS_RE.sub("", str(value))
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = text.replace("|", r"\|").replace("\n", "<br/>")
    return text


def _jinja_env() -> Environment:
    env = Environment(loader=FileSystemLoader(str(TEMPLATES_DIR)), autoescape=False)
    env.filters["md_cell"] = _sanitize_md_cell
    return env


def _fmt_dt(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def _atomic_write_text(
    target: Path,
    content: str,
    *,
    replace_retries: int,
    retry_wait_seconds: float,
) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_name(f"{target.name}.tmp")
    tmp_path.write_text(content, encoding="utf-8")
    retrying = Retrying(
        stop=stop_after_attempt(replace_retries),
        wait=wait_fixed(retry_wait_seconds),
        retry=retry_if_exception_type((PermissionError, TimeoutError)),
        reraise=True,
    )
    try:
        for attempt in retrying:
            with attempt:
                os.replace(tmp_path, target)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def render_local_docs(
    session: Session,
    local_docs_dir: Path,
    *,
    replace_retries: int = 3,
    retry_wait_seconds: float = 0.05,
) -> RenderResult:
    datasets = list(session.exec(select(Dataset).order_by(Dataset.dataset_id)).all())
    aliases = list(session.exec(select(DatasetAlias)).all())
    paper_links = list(session.exec(select(PaperDataset)).all())
    papers_by_id = {p.paper_id: p for p in session.exec(select(Paper)).all()}
    failures = list(session.exec(select(FailureLog).order_by(FailureLog.failed_at.desc(), FailureLog.log_id.desc())).all())

    unresolved_failed_ids = {log.dataset_id for log in failures if not log.resolved}
    for ds in datasets:
        if ds.status == "failed" and ds.dataset_id not in unresolved_failed_ids:
            raise DocSyncConsistencyError(
                f"状态矛盾：数据集 {ds.name} (id={ds.dataset_id}) 标记为 failed，但 FAILURE_LOGS 中无未修复失败记录。"
            )
        if ds.status == "downloaded" and not ds.mirror_path.strip():
            raise DocSyncConsistencyError(
                f"状态矛盾：数据集 {ds.name} (id={ds.dataset_id}) 标记为 downloaded，但 mirror_path 为空。"
            )

    aliases_by_ds: dict[int, list[DatasetAlias]] = {}
    for alias in aliases:
        aliases_by_ds.setdefault(alias.dataset_id, []).append(alias)

    papers_by_ds: dict[int, list[PaperRefDTO]] = {}
    for link in paper_links:
        paper = papers_by_id.get(link.paper_id)
        if paper is not None:
            papers_by_ds.setdefault(link.dataset_id, []).append(
                PaperRefDTO(paper_id=paper.paper_id, title=paper.title, venue=paper.venue, year=paper.year)
            )

    dto_list: list[DatasetDTO] = []
    for ds in datasets:
        assert ds.dataset_id is not None
        ds_aliases = aliases_by_ds.get(ds.dataset_id, [])
        dto_list.append(
            DatasetDTO(
                dataset_id=ds.dataset_id,
                slug=ds.slug,
                name=ds.name,
                aliases=[a.alias_name for a in ds_aliases],
                normalized_name=ds.normalized_name,
                normalized_aliases=[a.normalized_alias for a in ds_aliases],
                acquisition_type=ds.acquisition_type,  # type: ignore[arg-type]
                access_url=ds.access_url,
                access_method=ds.access_method,
                status=ds.status,  # type: ignore[arg-type]
                mirror_path=ds.mirror_path,
                downloaded_at=_fmt_dt(ds.downloaded_at),
                file_size=ds.file_size,
                sha256=ds.sha256,
                domain=ds.domain,
                summary=ds.summary,
                source_papers=papers_by_ds.get(ds.dataset_id, []),
                updated_at=_fmt_dt(ds.updated_at),
            )
        )

    downloaded_dtos = [d for d in dto_list if d.status == "downloaded"]
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    catalog = CatalogJson(
        schema_version="1.0",
        generated_at=generated_at,
        total_datasets=len(dto_list),
        downloaded_count=len(downloaded_dtos),
        datasets=dto_list,
    )

    env = _jinja_env()
    manifest_text = env.get_template("manifest.md.j2").render(
        generated_at=generated_at,
        total_datasets=catalog.total_datasets,
        downloaded_count=catalog.downloaded_count,
        datasets=dto_list,
    )
    downloads_text = env.get_template("downloads.md.j2").render(
        generated_at=generated_at,
        downloaded=downloaded_dtos,
    )
    failure_rows = [
        {
            "failed_at": _fmt_dt(log.failed_at),
            "dataset_name": log.dataset_name,
            "item_id": log.item_id,
            "retry_count": log.retry_count,
            "error_reason": log.error_reason,
            "resolved": log.resolved,
        }
        for log in failures
    ]
    failures_text = env.get_template("failures.md.j2").render(
        generated_at=generated_at,
        failures=failure_rows,
    )
    catalog_text = catalog.model_dump_json(indent=2)

    manifest_path = local_docs_dir / "数据集清单.md"
    downloads_path = local_docs_dir / "数据下载文档.md"
    failures_path = local_docs_dir / "失败记录.md"
    catalog_path = local_docs_dir / "catalog.json"

    for path, text_body in (
        (manifest_path, manifest_text),
        (downloads_path, downloads_text),
        (failures_path, failures_text),
        (catalog_path, catalog_text),
    ):
        _atomic_write_text(
            path,
            text_body,
            replace_retries=replace_retries,
            retry_wait_seconds=retry_wait_seconds,
        )

    return RenderResult(
        manifest_path=manifest_path,
        downloads_path=downloads_path,
        failures_path=failures_path,
        catalog_path=catalog_path,
        catalog=catalog,
    )


def _validate_receipt(receipt: object, remote_path: str, expected_size: int) -> RemoteFileMeta:
    if not isinstance(receipt, RemoteFileMeta) or not receipt.path:
        raise DocSyncPublishError(f"存储适配器返回异常回执 ({remote_path}): {receipt!r}")
    if receipt.size != expected_size:
        raise StorageSizeConflictError(remote_path, expected_size=expected_size, actual_size=receipt.size)
    return receipt


def render_and_publish(
    session: Session,
    storage: StorageAdapter,
    local_docs_dir: Path,
    *,
    remote_root: str = "/ts_dataset_mirror",
) -> SyncReport:
    rendered = render_local_docs(session, local_docs_dir)
    root = remote_root.rstrip("/")
    targets = (
        (rendered.catalog_path, f"{root}/catalog.json"),
        (rendered.manifest_path, f"{root}/docs/数据集清单.md"),
        (rendered.downloads_path, f"{root}/docs/数据下载文档.md"),
        (rendered.failures_path, f"{root}/docs/失败记录.md"),
    )
    uploaded: list[str] = []
    for local_path, remote_path in targets:
        receipt = storage.upload_file(local_path, remote_path, verify_size=True)
        _validate_receipt(receipt, remote_path, local_path.stat().st_size)
        uploaded.append(remote_path)
    return SyncReport(
        uploaded_files=uploaded,
        catalog_generated_at=rendered.catalog.generated_at,
        pending_doc_sync=False,
    )


def publish_dataset(
    session: Session,
    storage: StorageAdapter,
    dataset_id: int,
    local_file: Path,
    local_docs_dir: Path,
    *,
    remote_root: str = "/ts_dataset_mirror",
) -> SyncReport:
    if not local_file.is_file():
        raise FileNotFoundError(f"待上传本地实体文件不存在: {local_file}")
    ds = session.get(Dataset, dataset_id)
    if ds is None:
        raise ValueError(f"数据集不存在: dataset_id={dataset_id}")
    if not ds.mirror_path.strip():
        raise ValueError(f"数据集 {ds.name} 缺少目标 mirror_path，禁止上传。")

    # 步骤 ① & ②：先上传实体文件并强制校验远端大小与回执
    receipt = storage.upload_file(local_file, ds.mirror_path, verify_size=True)
    _validate_receipt(receipt, ds.mirror_path, local_file.stat().st_size)

    # 步骤 ③：实体落盘校验通过后，再覆盖上传权威 catalog.json 与 3 份 .md
    try:
        report = render_and_publish(session, storage, local_docs_dir, remote_root=remote_root)
    except StorageError as exc:
        raise DocSyncPublishError(
            f"实体已上传成功，但清单同步超时/失败，需执行补偿同步: {exc}",
            pending_doc_sync=True,
        ) from exc

    return SyncReport(
        uploaded_files=[ds.mirror_path, *report.uploaded_files],
        catalog_generated_at=report.catalog_generated_at,
        pending_doc_sync=False,
    )


def delete_dataset_safely(
    session: Session,
    storage: StorageAdapter,
    dataset_id: int,
    local_docs_dir: Path,
    *,
    remote_root: str = "/ts_dataset_mirror",
) -> SyncReport:
    ds = session.get(Dataset, dataset_id)
    if ds is None:
        raise ValueError(f"数据集不存在: dataset_id={dataset_id}")
    mirror_path = ds.mirror_path.strip()

    # 步骤 ①：删除本地库记录（级联清理别名与论文关联）
    session.delete(ds)
    session.commit()

    # 步骤 ②：先覆盖网盘 catalog.json 与 3 份 .md 移除该条目，杜绝实验室端拿到死链
    report = render_and_publish(session, storage, local_docs_dir, remote_root=remote_root)

    # 步骤 ③：最后删除百度网盘实体文件/目录
    if mirror_path:
        remote = PurePosixPath(mirror_path)
        storage.remove_path(str(remote.parent), [remote.name])

    return report
