from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from typing import Any
from uuid import uuid4

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship
from sqlalchemy.types import TypeDecorator


class SourceCategory(StrEnum):
    OFFICIAL_DOCUMENTATION = "official_documentation"
    RESEARCH_PAPERS = "research_papers"
    ENGINEERING_BLOGS = "engineering_blogs"
    BENCHMARKS = "benchmarks"
    TECHNICAL_ARTICLES = "technical_articles"
    OTHER = "other"


class SourceType(StrEnum):
    WEB_PAGE = "web_page"


class DocumentStatus(StrEnum):
    READY = "ready"
    FAILED = "failed"


class IngestionStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    UNCHANGED = "unchanged"
    FAILED = "failed"


class DocumentIndexStatus(StrEnum):
    PENDING = "pending"
    PROCESSING = "processing"
    INDEXED = "indexed"
    FAILED = "failed"
    OUTDATED = "outdated"


class IndexingRunStatus(StrEnum):
    PENDING = "pending"
    PROCESSING = "processing"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    INTERRUPTED = "interrupted"


class IndexingRunKind(StrEnum):
    DOCUMENT = "document"
    BATCH = "batch"
    RETRY = "retry"
    RECONCILE = "reconcile"


class IndexingItemStatus(StrEnum):
    PENDING = "pending"
    PROCESSING = "processing"
    INDEXED = "indexed"
    FAILED = "failed"
    OUTDATED = "outdated"
    SKIPPED = "skipped"
    INTERRUPTED = "interrupted"


class CollectionLifecycle(StrEnum):
    ACTIVE = "active"
    RETAINED = "retained"
    BUILDING = "building"
    FAILED = "failed"
    RETIRED = "retired"


def utc_now() -> datetime:
    return datetime.now(UTC)


def new_id() -> str:
    return str(uuid4())


class UTCDateTime(TypeDecorator[datetime]):
    impl = String(32)
    cache_ok = True

    def process_bind_param(self, value: datetime | None, dialect: Any) -> str | None:
        if value is None:
            return None
        if value.tzinfo is None:
            raise ValueError("UTC timestamps must be timezone-aware")
        return value.astimezone(UTC).isoformat()

    def process_result_value(self, value: str | None, dialect: Any) -> datetime | None:
        if value is None:
            return None
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)


class Base(DeclarativeBase):
    pass


class SchemaVersion(Base):
    __tablename__ = "schema_version"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    version: Mapped[str] = mapped_column(String(32), nullable=False)


class Source(Base):
    __tablename__ = "sources"
    __table_args__ = (
        CheckConstraint(
            "category IN ('official_documentation', 'research_papers', 'engineering_blogs', "
            "'benchmarks', 'technical_articles', 'other')",
            name="ck_sources_category",
        ),
        CheckConstraint("source_type = 'web_page'", name="ck_sources_type"),
        Index("ix_sources_category_enabled", "category", "enabled"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    url: Mapped[str] = mapped_column(String(2048), nullable=False)
    normalized_url: Mapped[str] = mapped_column(String(2048), nullable=False, unique=True)
    description: Mapped[str | None] = mapped_column(String(2000))
    category: Mapped[str] = mapped_column(String(40), nullable=False, default="other")
    source_type: Mapped[str] = mapped_column(String(32), nullable=False, default="web_page")
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False, default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False, default=utc_now)
    last_ingested_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    last_run_status: Mapped[str | None] = mapped_column(String(20))
    last_run_error_code: Mapped[str | None] = mapped_column(String(40))

    documents: Mapped[list[Document]] = relationship(back_populates="source")
    runs: Mapped[list[IngestionRun]] = relationship(back_populates="source")


class Document(Base):
    __tablename__ = "documents"
    __table_args__ = (
        CheckConstraint(
            "category IN ('official_documentation', 'research_papers', 'engineering_blogs', "
            "'benchmarks', 'technical_articles', 'other')",
            name="ck_documents_category",
        ),
        CheckConstraint("status IN ('ready', 'failed')", name="ck_documents_status"),
        Index("ix_documents_source_category", "source_id", "category"),
        Index("ix_documents_category_status", "category", "status"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    source_id: Mapped[str | None] = mapped_column(
        ForeignKey("sources.id", ondelete="SET NULL"), nullable=True
    )
    original_url: Mapped[str] = mapped_column(String(2048), nullable=False)
    normalized_url: Mapped[str] = mapped_column(String(2048), nullable=False, unique=True)
    final_url: Mapped[str] = mapped_column(String(2048), nullable=False)
    canonical_url: Mapped[str | None] = mapped_column(String(2048))
    title: Mapped[str] = mapped_column(String(500), nullable=False)
    description: Mapped[str | None] = mapped_column(String(2000))
    content: Mapped[str] = mapped_column(nullable=False)
    content_truncated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    category: Mapped[str] = mapped_column(String(40), nullable=False, default="other")
    published_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    retrieved_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False, default=utc_now)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="ready")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    chunk_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    char_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False, default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False, default=utc_now)

    source: Mapped[Source | None] = relationship(back_populates="documents")
    chunks: Mapped[list[Chunk]] = relationship(
        back_populates="document", cascade="all, delete-orphan", passive_deletes=True
    )
    runs: Mapped[list[IngestionRun]] = relationship(back_populates="document")


class Chunk(Base):
    __tablename__ = "chunks"
    __table_args__ = (
        UniqueConstraint("document_id", "chunk_index", name="uq_chunks_document_index"),
        Index("ix_chunks_document_id", "document_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    document_id: Mapped[str] = mapped_column(
        ForeignKey("documents.id", ondelete="CASCADE"), nullable=False
    )
    chunk_index: Mapped[int] = mapped_column(Integer, nullable=False)
    text: Mapped[str] = mapped_column(nullable=False)
    char_count: Mapped[int] = mapped_column(Integer, nullable=False)
    token_estimate: Mapped[int] = mapped_column(Integer, nullable=False)
    heading_path: Mapped[str] = mapped_column(String(1000), nullable=False, default="")
    start_offset: Mapped[int] = mapped_column(Integer, nullable=False)
    end_offset: Mapped[int] = mapped_column(Integer, nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)

    document: Mapped[Document] = relationship(back_populates="chunks")


class IngestionRun(Base):
    __tablename__ = "ingestion_runs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending', 'running', 'succeeded', 'unchanged', 'failed')",
            name="ck_ingestion_runs_status",
        ),
        Index("ix_ingestion_runs_source_id", "source_id"),
        Index("ix_ingestion_runs_status_created", "status", "created_at"),
        Index(
            "uq_ingestion_runs_active_url_key",
            "url_key",
            unique=True,
            sqlite_where=text("status IN ('pending', 'running')"),
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    source_id: Mapped[str | None] = mapped_column(
        ForeignKey("sources.id", ondelete="SET NULL"), nullable=True
    )
    document_id: Mapped[str | None] = mapped_column(
        ForeignKey("documents.id", ondelete="SET NULL"), nullable=True
    )
    requested_url: Mapped[str] = mapped_column(String(2048), nullable=False)
    url_key: Mapped[str] = mapped_column(String(2048), nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending")
    duplicate: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    error_code: Mapped[str | None] = mapped_column(String(40))
    error_message: Mapped[str | None] = mapped_column(String(300))
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False, default=utc_now)
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    chunks_created: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    content_hash: Mapped[str | None] = mapped_column(String(64))
    previous_content_hash: Mapped[str | None] = mapped_column(String(64))

    source: Mapped[Source | None] = relationship(back_populates="runs")
    document: Mapped[Document | None] = relationship(back_populates="runs")


class EmbeddingConfiguration(Base):
    __tablename__ = "embedding_configurations"
    __table_args__ = (
        CheckConstraint(
            "lifecycle_state IN ('active', 'retained', 'building', 'failed', 'retired')",
            name="ck_embedding_configurations_lifecycle",
        ),
        CheckConstraint("vector_dimension IS NULL OR vector_dimension > 0"),
        Index("ix_embedding_configurations_lifecycle", "lifecycle_state"),
    )

    configuration_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    collection_name: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    configuration_json: Mapped[str] = mapped_column(Text, nullable=False)
    model_name: Mapped[str] = mapped_column(String(128), nullable=False)
    model_digest: Mapped[str] = mapped_column(String(128), nullable=False)
    vector_dimension: Mapped[int | None] = mapped_column(Integer)
    prefix_strategy: Mapped[str] = mapped_column(String(64), nullable=False)
    lifecycle_state: Mapped[str] = mapped_column(String(16), nullable=False)
    last_error_code: Mapped[str | None] = mapped_column(String(40))
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False, default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False, default=utc_now)

    runs: Mapped[list[IndexingRun]] = relationship(back_populates="configuration")


class IndexingControl(Base):
    __tablename__ = "indexing_control"

    id: Mapped[str] = mapped_column(String(16), primary_key=True, default="active")
    active_configuration_id: Mapped[str | None] = mapped_column(
        ForeignKey("embedding_configurations.configuration_id", ondelete="RESTRICT")
    )
    updated_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False, default=utc_now)


class IndexingRun(Base):
    __tablename__ = "indexing_runs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending', 'processing', 'succeeded', 'failed', 'interrupted')",
            name="ck_indexing_runs_status",
        ),
        CheckConstraint("kind IN ('document', 'batch', 'retry', 'reconcile')"),
        Index("ix_indexing_runs_status_created", "status", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="pending")
    configuration_id: Mapped[str | None] = mapped_column(
        ForeignKey("embedding_configurations.configuration_id", ondelete="SET NULL")
    )
    selected_documents: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    generated_chunks: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    reused_chunks: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    skipped_chunks: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    indexed_chunks: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_chunks: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    reset_attempts_requested: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    error_code: Mapped[str | None] = mapped_column(String(40))
    error_message: Mapped[str | None] = mapped_column(String(300))
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False, default=utc_now)
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())

    configuration: Mapped[EmbeddingConfiguration | None] = relationship(back_populates="runs")
    items: Mapped[list[IndexingRunItem]] = relationship(
        back_populates="run", cascade="all, delete-orphan"
    )


class IndexingRunItem(Base):
    __tablename__ = "indexing_run_items"
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending', 'processing', 'indexed', 'failed', 'outdated', "
            "'skipped', 'interrupted')",
            name="ck_indexing_run_items_status",
        ),
        Index("ix_indexing_run_items_run_id", "run_id"),
        Index(
            "uq_indexing_run_items_active_document_configuration",
            "document_id_snapshot",
            "configuration_key",
            unique=True,
            sqlite_where=text("status IN ('pending', 'processing')"),
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    run_id: Mapped[str] = mapped_column(
        ForeignKey("indexing_runs.id", ondelete="CASCADE"), nullable=False
    )
    document_id: Mapped[str | None] = mapped_column(ForeignKey("documents.id", ondelete="SET NULL"))
    document_id_snapshot: Mapped[str] = mapped_column(String(36), nullable=False)
    configuration_id: Mapped[str | None] = mapped_column(
        ForeignKey("embedding_configurations.configuration_id", ondelete="SET NULL")
    )
    configuration_key: Mapped[str] = mapped_column(String(80), nullable=False)
    document_version: Mapped[int] = mapped_column(Integer, nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="pending")
    attempt_number: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    error_code: Mapped[str | None] = mapped_column(String(40))
    error_message: Mapped[str | None] = mapped_column(String(300))
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False, default=utc_now)
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime())

    run: Mapped[IndexingRun] = relationship(back_populates="items")


class DocumentIndexState(Base):
    __tablename__ = "document_index_states"
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending', 'processing', 'indexed', 'failed', 'outdated')",
            name="ck_document_index_states_status",
        ),
        CheckConstraint("attempt_count >= 0", name="ck_document_index_states_attempt_count"),
        UniqueConstraint("document_id", "configuration_id", name="uq_document_index_configuration"),
        Index("ix_document_index_states_configuration_status", "configuration_id", "status"),
    )

    document_id: Mapped[str] = mapped_column(
        ForeignKey("documents.id", ondelete="CASCADE"), primary_key=True
    )
    configuration_id: Mapped[str] = mapped_column(
        ForeignKey("embedding_configurations.configuration_id", ondelete="RESTRICT"),
        primary_key=True,
    )
    model_name: Mapped[str] = mapped_column(String(128), nullable=False)
    model_digest: Mapped[str] = mapped_column(String(128), nullable=False)
    vector_dimension: Mapped[int] = mapped_column(Integer, nullable=False)
    document_version: Mapped[int] = mapped_column(Integer, nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="pending")
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_run_id: Mapped[str | None] = mapped_column(
        ForeignKey("indexing_runs.id", ondelete="SET NULL")
    )
    last_indexed_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    error_code: Mapped[str | None] = mapped_column(String(40))
    error_message: Mapped[str | None] = mapped_column(String(300))
    updated_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False, default=utc_now)


class VectorCleanupOutbox(Base):
    __tablename__ = "vector_cleanup_outbox"
    __table_args__ = (
        CheckConstraint("attempt_count >= 0", name="ck_vector_cleanup_attempt_count"),
        Index(
            "uq_vector_cleanup_outbox_pending_document",
            "document_id_snapshot",
            unique=True,
            sqlite_where=text("processed_at IS NULL"),
        ),
        Index("ix_vector_cleanup_outbox_due", "processed_at", "next_attempt_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    document_id_snapshot: Mapped[str] = mapped_column(String(36), nullable=False)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error_code: Mapped[str | None] = mapped_column(String(40))
    last_error_message: Mapped[str | None] = mapped_column(String(300))
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False, default=utc_now)
    next_attempt_at: Mapped[datetime] = mapped_column(
        UTCDateTime(), nullable=False, default=utc_now
    )
    last_attempt_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    processed_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
