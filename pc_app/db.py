from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    Engine,
    ForeignKey,
    Integer,
    SmallInteger,
    String,
    UniqueConstraint,
    event,
    text,
)
from sqlmodel import Field, Relationship, SQLModel, create_engine

from shared.config import DEFAULT_MAX_BATCH_BYTES

EPOCH_DT = datetime(1970, 1, 1, 0, 0, 0)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class SyncCursor(SQLModel, table=True):
    __tablename__ = "sync_cursors"

    source_key: str = Field(sa_column=Column(String(64), primary_key=True, nullable=False))
    source_name: str = Field(sa_column=Column(String(128), nullable=False))
    source_type: str = Field(sa_column=Column(String(32), nullable=False))
    last_cursor: Optional[str] = Field(default=None, sa_column=Column(String(64), nullable=True))
    last_run_at: datetime = Field(
        default_factory=_utcnow,
        sa_column=Column(DateTime, nullable=False, server_default=text("CURRENT_TIMESTAMP")),
    )
    enabled: bool = Field(
        default=True,
        sa_column=Column(Boolean, nullable=False, server_default=text("1")),
    )

    papers: list["Paper"] = Relationship(back_populates="source")


class Paper(SQLModel, table=True):
    __tablename__ = "papers"
    __table_args__ = (
        CheckConstraint("year >= 1900 AND year <= 2100", name="ck_papers_year"),
        CheckConstraint(
            "status IN ('fetched','parsed','extracted','skipped','failed')",
            name="ck_papers_status",
        ),
    )

    paper_id: str = Field(sa_column=Column(String(64), primary_key=True, nullable=False))
    source_key: str = Field(
        sa_column=Column(
            String(64),
            ForeignKey("sync_cursors.source_key", ondelete="RESTRICT"),
            nullable=False,
        )
    )
    title: str = Field(sa_column=Column(String(512), nullable=False))
    normalized_title: str = Field(sa_column=Column(String(512), unique=True, nullable=False))
    venue: str = Field(sa_column=Column(String(128), nullable=False))
    year: int = Field(sa_column=Column(SmallInteger, nullable=False))
    doi: Optional[str] = Field(default=None, sa_column=Column(String(128), unique=True, nullable=True))
    pdf_url: str = Field(default="", sa_column=Column(String(1024), nullable=False, server_default=text("''")))
    repo_url: str = Field(default="", sa_column=Column(String(512), nullable=False, server_default=text("''")))
    status: str = Field(
        default="fetched",
        sa_column=Column(String(24), nullable=False, server_default=text("'fetched'")),
    )
    created_at: datetime = Field(
        default_factory=_utcnow,
        sa_column=Column(DateTime, nullable=False, server_default=text("CURRENT_TIMESTAMP")),
    )

    source: Optional[SyncCursor] = Relationship(back_populates="papers")
    dataset_links: list["PaperDataset"] = Relationship(
        back_populates="paper",
        sa_relationship_kwargs={"passive_deletes": True},
    )


class Dataset(SQLModel, table=True):
    __tablename__ = "datasets"
    __table_args__ = (
        CheckConstraint(
            "acquisition_type IN ('direct_download','code_build','manual_or_unknown')",
            name="ck_datasets_acquisition_type",
        ),
        CheckConstraint(
            "status IN ('pending','running','downloaded','failed')",
            name="ck_datasets_status",
        ),
    )

    dataset_id: Optional[int] = Field(
        default=None,
        sa_column=Column(Integer, primary_key=True, autoincrement=True, nullable=False),
    )
    slug: str = Field(sa_column=Column(String(128), unique=True, nullable=False))
    name: str = Field(sa_column=Column(String(128), nullable=False))
    normalized_name: str = Field(sa_column=Column(String(128), unique=True, nullable=False))
    acquisition_type: str = Field(sa_column=Column(String(24), nullable=False))
    access_url: str = Field(default="", sa_column=Column(String(1024), nullable=False, server_default=text("''")))
    access_method: str = Field(sa_column=Column(String(512), nullable=False))
    status: str = Field(
        default="pending",
        sa_column=Column(String(24), nullable=False, server_default=text("'pending'")),
    )
    mirror_path: str = Field(default="", sa_column=Column(String(512), nullable=False, server_default=text("''")))
    downloaded_at: datetime = Field(
        default=EPOCH_DT,
        sa_column=Column(DateTime, nullable=False, server_default=text("'1970-01-01 00:00:00'")),
    )
    file_size: int = Field(default=0, sa_column=Column(BigInteger, nullable=False, server_default=text("0")))
    sha256: str = Field(default="", sa_column=Column(String(64), nullable=False, server_default=text("''")))
    domain: str = Field(default="待补全", sa_column=Column(String(64), nullable=False, server_default=text("'待补全'")))
    summary: str = Field(default="", sa_column=Column(String(2048), nullable=False, server_default=text("''")))
    updated_at: datetime = Field(
        default_factory=_utcnow,
        sa_column=Column(DateTime, nullable=False, server_default=text("CURRENT_TIMESTAMP")),
    )

    aliases: list["DatasetAlias"] = Relationship(
        back_populates="dataset",
        sa_relationship_kwargs={"passive_deletes": True},
    )
    paper_links: list["PaperDataset"] = Relationship(
        back_populates="dataset",
        sa_relationship_kwargs={"passive_deletes": True},
    )
    batch_items: list["BatchItem"] = Relationship(
        back_populates="dataset",
        sa_relationship_kwargs={"passive_deletes": True},
    )
    failure_logs: list["FailureLog"] = Relationship(
        back_populates="dataset",
        sa_relationship_kwargs={"passive_deletes": True},
    )


class PaperDataset(SQLModel, table=True):
    __tablename__ = "paper_datasets"
    __table_args__ = (UniqueConstraint("paper_id", "dataset_id", name="uq_paper_dataset"),)

    id: Optional[int] = Field(
        default=None,
        sa_column=Column(Integer, primary_key=True, autoincrement=True, nullable=False),
    )
    paper_id: str = Field(
        sa_column=Column(String(64), ForeignKey("papers.paper_id", ondelete="CASCADE"), nullable=False)
    )
    dataset_id: int = Field(
        sa_column=Column(Integer, ForeignKey("datasets.dataset_id", ondelete="CASCADE"), nullable=False)
    )
    evidence: str = Field(default="", sa_column=Column(String(2048), nullable=False, server_default=text("''")))
    discovered_at: datetime = Field(
        default_factory=_utcnow,
        sa_column=Column(DateTime, nullable=False, server_default=text("CURRENT_TIMESTAMP")),
    )

    paper: Optional[Paper] = Relationship(back_populates="dataset_links")
    dataset: Optional[Dataset] = Relationship(back_populates="paper_links")


class DatasetAlias(SQLModel, table=True):
    __tablename__ = "dataset_aliases"

    alias_id: Optional[int] = Field(
        default=None,
        sa_column=Column(Integer, primary_key=True, autoincrement=True, nullable=False),
    )
    dataset_id: int = Field(
        sa_column=Column(Integer, ForeignKey("datasets.dataset_id", ondelete="CASCADE"), nullable=False)
    )
    alias_name: str = Field(sa_column=Column(String(128), nullable=False))
    normalized_alias: str = Field(sa_column=Column(String(128), unique=True, nullable=False))

    dataset: Optional[Dataset] = Relationship(back_populates="aliases")


class BatchJob(SQLModel, table=True):
    __tablename__ = "batch_jobs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('planning','running','paused_cleanup','completed','failed')",
            name="ck_batch_jobs_status",
        ),
    )

    batch_id: str = Field(sa_column=Column(String(64), primary_key=True, nullable=False))
    thread_id: str = Field(sa_column=Column(String(64), unique=True, nullable=False))
    target_size: int = Field(default=5, sa_column=Column(SmallInteger, nullable=False, server_default=text("5")))
    max_batch_bytes: int = Field(
        default=DEFAULT_MAX_BATCH_BYTES,
        sa_column=Column(BigInteger, nullable=False, server_default=text(str(DEFAULT_MAX_BATCH_BYTES))),
    )
    staged_bytes: int = Field(
        default=0,
        sa_column=Column(BigInteger, nullable=False, server_default=text("0")),
    )
    status: str = Field(
        default="planning",
        sa_column=Column(String(24), nullable=False, server_default=text("'planning'")),
    )
    staging_cleared: bool = Field(
        default=False,
        sa_column=Column(Boolean, nullable=False, server_default=text("0")),
    )
    created_at: datetime = Field(
        default_factory=_utcnow,
        sa_column=Column(DateTime, nullable=False, server_default=text("CURRENT_TIMESTAMP")),
    )
    finished_at: Optional[datetime] = Field(default=None, sa_column=Column(DateTime, nullable=True))

    items: list["BatchItem"] = Relationship(
        back_populates="batch",
        sa_relationship_kwargs={"passive_deletes": True},
    )


class BatchItem(SQLModel, table=True):
    __tablename__ = "batch_items"
    __table_args__ = (
        CheckConstraint("branch_type IN ('direct_download','code_build')", name="ck_batch_items_branch"),
    )

    item_id: Optional[int] = Field(
        default=None,
        sa_column=Column(Integer, primary_key=True, autoincrement=True, nullable=False),
    )
    batch_id: str = Field(
        sa_column=Column(String(64), ForeignKey("batch_jobs.batch_id", ondelete="CASCADE"), nullable=False)
    )
    dataset_id: int = Field(
        sa_column=Column(Integer, ForeignKey("datasets.dataset_id", ondelete="CASCADE"), nullable=False)
    )
    branch_type: str = Field(sa_column=Column(String(24), nullable=False))
    checkpoint_ok: bool = Field(
        default=False,
        sa_column=Column(Boolean, nullable=False, server_default=text("0")),
    )
    retry_count: int = Field(default=0, sa_column=Column(SmallInteger, nullable=False, server_default=text("0")))
    staged_artifact: Optional[str] = Field(default=None, sa_column=Column(String, nullable=True))
    executed_at: Optional[datetime] = Field(default=None, sa_column=Column(DateTime, nullable=True))

    batch: Optional[BatchJob] = Relationship(back_populates="items")
    dataset: Optional[Dataset] = Relationship(back_populates="batch_items")
    failure_logs: list["FailureLog"] = Relationship(
        back_populates="item",
        sa_relationship_kwargs={"passive_deletes": True},
    )


class FailureLog(SQLModel, table=True):
    __tablename__ = "failure_logs"

    log_id: Optional[int] = Field(
        default=None,
        sa_column=Column(Integer, primary_key=True, autoincrement=True, nullable=False),
    )
    dataset_id: int = Field(
        sa_column=Column(Integer, ForeignKey("datasets.dataset_id", ondelete="CASCADE"), nullable=False)
    )
    item_id: int = Field(
        sa_column=Column(Integer, ForeignKey("batch_items.item_id", ondelete="CASCADE"), nullable=False)
    )
    dataset_name: str = Field(sa_column=Column(String(128), nullable=False))
    retry_count: int = Field(default=3, sa_column=Column(SmallInteger, nullable=False, server_default=text("3")))
    error_reason: str = Field(sa_column=Column(String(1024), nullable=False))
    resolved: bool = Field(
        default=False,
        sa_column=Column(Boolean, nullable=False, server_default=text("0")),
    )
    failed_at: datetime = Field(
        default_factory=_utcnow,
        sa_column=Column(DateTime, nullable=False, server_default=text("CURRENT_TIMESTAMP")),
    )

    dataset: Optional[Dataset] = Relationship(back_populates="failure_logs")
    item: Optional[BatchItem] = Relationship(back_populates="failure_logs")


class SystemSetting(SQLModel, table=True):
    __tablename__ = "system_settings"

    config_key: str = Field(sa_column=Column(String(64), primary_key=True, nullable=False))
    config_value: str = Field(sa_column=Column(String(512), nullable=False))
    description: Optional[str] = Field(default=None, sa_column=Column(String(256), nullable=True))
    updated_at: datetime = Field(
        default_factory=_utcnow,
        sa_column=Column(DateTime, nullable=False, server_default=text("CURRENT_TIMESTAMP")),
    )


def create_db_engine(db_url: str, *, busy_timeout_ms: int = 5000) -> Engine:
    is_sqlite = db_url.startswith("sqlite")
    is_memory = ":memory:" in db_url
    connect_args = (
        {"check_same_thread": False, "timeout": busy_timeout_ms / 1000.0} if is_sqlite else {}
    )
    engine = create_engine(db_url, connect_args=connect_args)

    if is_sqlite:
        @event.listens_for(engine, "connect")
        def _set_sqlite_pragmas(dbapi_conn, _conn_record) -> None:  # type: ignore[no-untyped-def]
            cur = dbapi_conn.cursor()
            cur.execute("PRAGMA foreign_keys=ON")
            cur.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
            if not is_memory:
                cur.execute("PRAGMA journal_mode=WAL")
            cur.close()

    return engine


def init_db(engine: Engine) -> None:
    SQLModel.metadata.create_all(engine)
    if engine.dialect.name == "sqlite":
        with engine.begin() as conn:
            cols = {row[1] for row in conn.exec_driver_sql("PRAGMA table_info(batch_jobs)").fetchall()}
            if cols and "max_batch_bytes" not in cols:
                conn.exec_driver_sql(
                    f"ALTER TABLE batch_jobs ADD COLUMN max_batch_bytes BIGINT NOT NULL DEFAULT {DEFAULT_MAX_BATCH_BYTES}"
                )
            if cols and "staged_bytes" not in cols:
                conn.exec_driver_sql(
                    "ALTER TABLE batch_jobs ADD COLUMN staged_bytes BIGINT NOT NULL DEFAULT 0"
                )
            item_cols = {row[1] for row in conn.exec_driver_sql("PRAGMA table_info(batch_items)").fetchall()}
            if "staged_artifact" not in item_cols:
                conn.exec_driver_sql("ALTER TABLE batch_items ADD COLUMN staged_artifact TEXT")

        # 早期库缺少 failed 状态。SQLite 不能就地修改 CHECK，保留原列与所有子表记录。
        with engine.connect() as conn:
            ddl = conn.exec_driver_sql("SELECT sql FROM sqlite_master WHERE name='batch_jobs'").scalar_one()
            legacy = "'planning','running','paused_cleanup','completed'"
            if legacy + ")" in ddl:
                conn.commit()
                conn.exec_driver_sql("PRAGMA foreign_keys=OFF")
                try:
                    conn.exec_driver_sql("BEGIN IMMEDIATE")
                    conn.exec_driver_sql(ddl.replace("CREATE TABLE batch_jobs", "CREATE TABLE batch_jobs_new", 1)
                                         .replace(legacy, legacy + ",'failed'", 1))
                    conn.exec_driver_sql("INSERT INTO batch_jobs_new SELECT * FROM batch_jobs")
                    conn.exec_driver_sql("DROP TABLE batch_jobs")
                    conn.exec_driver_sql("ALTER TABLE batch_jobs_new RENAME TO batch_jobs")
                    if conn.exec_driver_sql("PRAGMA foreign_key_check").first():
                        raise RuntimeError("批次表迁移未通过外键检查")
                    conn.commit()
                finally:
                    conn.rollback()
                    conn.exec_driver_sql("PRAGMA foreign_keys=ON")
