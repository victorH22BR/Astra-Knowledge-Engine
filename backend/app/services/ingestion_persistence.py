from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import delete, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.db.database import Engine
from app.db.models import (
    Chunk,
    Document,
    DocumentChangeEventKind,
    IngestionRun,
    IngestionStatus,
    Source,
    utc_now,
)
from app.services.chunker import ChunkResult
from app.services.extractor import ExtractedContent
from app.services.fetcher import FetchedPage
from app.services.indexing_persistence import mark_states_for_document_mutation
from app.services.migration_persistence import record_document_change_event
from app.services.url_security import normalize_url, validate_url_syntax


class ActiveRunExists(Exception):
    def __init__(self, run_id: str) -> None:
        self.run_id = run_id
        super().__init__("An ingestion for this URL is already active")


class SourceMissing(Exception):
    pass


class SourceDisabled(Exception):
    pass


@dataclass(frozen=True)
class RunSnapshot:
    id: str
    source_id: str | None
    document_id: str | None
    requested_url: str
    status: str
    error_code: str | None
    error_message: str | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    chunks_created: int
    content_hash: str | None
    previous_content_hash: str | None
    duplicate: bool


def _snapshot(run: IngestionRun) -> RunSnapshot:
    return RunSnapshot(
        id=run.id,
        source_id=run.source_id,
        document_id=run.document_id,
        requested_url=run.requested_url,
        status=run.status,
        error_code=run.error_code,
        error_message=run.error_message,
        created_at=run.created_at,
        started_at=run.started_at,
        finished_at=run.finished_at,
        chunks_created=run.chunks_created,
        content_hash=run.content_hash,
        previous_content_hash=run.previous_content_hash,
        duplicate=run.duplicate,
    )


def create_pending_run(
    engine: Engine,
    settings: Settings,
    requested_url: str,
    *,
    source_id: str | None = None,
) -> RunSnapshot:
    try:
        with Session(engine) as session, session.begin():
            source = None
            if source_id:
                source = session.get(Source, source_id)
                if source is None:
                    raise SourceMissing
                if not source.enabled:
                    raise SourceDisabled
                requested_url = source.url

            validated = validate_url_syntax(requested_url, settings)
            url_key = normalize_url(validated.value, settings)
            active = session.scalar(
                select(IngestionRun).where(
                    IngestionRun.url_key == url_key,
                    IngestionRun.status.in_(
                        [IngestionStatus.PENDING.value, IngestionStatus.RUNNING.value]
                    ),
                )
            )
            if active:
                raise ActiveRunExists(active.id)

            run = IngestionRun(
                source_id=source_id,
                requested_url=validated.value,
                url_key=url_key,
                status=IngestionStatus.PENDING.value,
                chunks_created=0,
            )
            session.add(run)
            if source:
                source.last_run_status = IngestionStatus.PENDING.value
                source.last_run_error_code = None
            session.flush()
            return _snapshot(run)
    except IntegrityError:
        with Session(engine) as session:
            active = session.scalar(
                select(IngestionRun).where(
                    IngestionRun.url_key == url_key,
                    IngestionRun.status.in_(
                        [IngestionStatus.PENDING.value, IngestionStatus.RUNNING.value]
                    ),
                )
            )
            if active:
                raise ActiveRunExists(active.id) from None
        raise


def mark_run_running(engine: Engine, run_id: str) -> None:
    with Session(engine) as session, session.begin():
        run = session.get(IngestionRun, run_id)
        if run is None:
            raise LookupError("Ingestion run not found")
        if run.status != IngestionStatus.PENDING.value:
            return
        run.status = IngestionStatus.RUNNING.value
        run.started_at = utc_now()
        if run.source_id:
            source = session.get(Source, run.source_id)
            if source:
                source.last_run_status = IngestionStatus.RUNNING.value


def mark_run_failed(
    engine: Engine,
    run_id: str,
    code: str,
    message: str,
    *,
    finished_at: datetime | None = None,
) -> None:
    with Session(engine) as session, session.begin():
        run = session.get(IngestionRun, run_id)
        if run is None or run.status not in {
            IngestionStatus.PENDING.value,
            IngestionStatus.RUNNING.value,
        }:
            return
        run.status = IngestionStatus.FAILED.value
        run.error_code = code
        run.error_message = message
        run.finished_at = finished_at or utc_now()
        if run.source_id:
            source = session.get(Source, run.source_id)
            if source:
                source.last_run_status = IngestionStatus.FAILED.value
                source.last_run_error_code = code


def recover_interrupted_runs(engine: Engine) -> int:
    with Session(engine) as session, session.begin():
        runs = session.scalars(
            select(IngestionRun).where(
                IngestionRun.status.in_(
                    [IngestionStatus.PENDING.value, IngestionStatus.RUNNING.value]
                )
            )
        ).all()
        timestamp = utc_now()
        for run in runs:
            run.status = IngestionStatus.FAILED.value
            run.error_code = "interrupted"
            run.error_message = "The ingestion was interrupted before completion"
            run.finished_at = timestamp
            if run.source_id:
                source = session.get(Source, run.source_id)
                if source:
                    source.last_run_status = IngestionStatus.FAILED.value
                    source.last_run_error_code = "interrupted"
        return len(runs)


def persist_ingestion_result(
    engine: Engine,
    run_id: str,
    settings: Settings,
    page: FetchedPage,
    extracted: ExtractedContent,
    content: str,
    content_truncated: bool,
    chunks: list[ChunkResult],
    content_hash: str,
    canonical_url: str | None,
    one_time_category: str,
) -> RunSnapshot:
    with Session(engine) as session, session.begin():
        run = session.get(IngestionRun, run_id)
        if run is None:
            raise LookupError("Ingestion run not found")
        if run.status != IngestionStatus.RUNNING.value:
            raise RuntimeError("Ingestion run is not active")
        source = session.get(Source, run.source_id) if run.source_id else None
        category = source.category if source else one_time_category

        canonical_key = normalize_url(canonical_url, settings) if canonical_url else None
        document = session.scalar(select(Document).where(Document.normalized_url == run.url_key))
        if document is None and canonical_key:
            document = session.scalar(
                select(Document).where(
                    or_(
                        Document.normalized_url == canonical_key,
                        Document.canonical_url == canonical_key,
                    )
                )
            )
        if document is None:
            document = session.scalar(select(Document).where(Document.canonical_url == run.url_key))

        previous_hash: str | None = None
        duplicate = False
        chunks_created = 0
        document_event_kind: DocumentChangeEventKind | None = None
        status = IngestionStatus.SUCCEEDED.value

        if document and document.content_hash == content_hash:
            duplicate = document.normalized_url != run.url_key
            if not duplicate:
                previous_updated_at = document.updated_at
                document.retrieved_at = page.retrieved_at
                document.updated_at = previous_updated_at
            status = IngestionStatus.UNCHANGED.value
        elif document:
            previous_hash = document.content_hash
            session.execute(delete(Chunk).where(Chunk.document_id == document.id))
            document.original_url = run.requested_url
            document.final_url = page.final_url
            document.canonical_url = canonical_url
            document.title = extracted.title
            document.description = extracted.description
            document.content = content
            document.content_truncated = content_truncated
            document.category = category
            document.published_at = extracted.published_at
            document.retrieved_at = page.retrieved_at
            document.content_hash = content_hash
            document.status = "ready"
            document.version += 1
            document.chunk_count = len(chunks)
            document.char_count = len(content)
            document.updated_at = utc_now()
            if source:
                document.source_id = source.id
            mark_states_for_document_mutation(session, document)
            chunks_created = len(chunks)
            document_event_kind = DocumentChangeEventKind.UPSERT
        else:
            duplicate_document = session.scalar(
                select(Document).where(Document.content_hash == content_hash)
            )
            if duplicate_document:
                document = duplicate_document
                duplicate = True
                status = IngestionStatus.UNCHANGED.value
            else:
                document = Document(
                    source_id=source.id if source else None,
                    original_url=run.requested_url,
                    normalized_url=run.url_key,
                    final_url=page.final_url,
                    canonical_url=canonical_url,
                    title=extracted.title,
                    description=extracted.description,
                    content=content,
                    content_truncated=content_truncated,
                    category=category,
                    published_at=extracted.published_at,
                    retrieved_at=page.retrieved_at,
                    content_hash=content_hash,
                    status="ready",
                    version=1,
                    chunk_count=len(chunks),
                    char_count=len(content),
                )
                session.add(document)
                session.flush()
                mark_states_for_document_mutation(session, document)
                chunks_created = len(chunks)
                document_event_kind = DocumentChangeEventKind.UPSERT

        if chunks_created:
            session.add_all(
                [
                    Chunk(
                        document_id=document.id,
                        chunk_index=chunk.chunk_index,
                        text=chunk.text,
                        char_count=chunk.char_count,
                        token_estimate=chunk.token_estimate,
                        heading_path=chunk.heading_path,
                        start_offset=chunk.start_offset,
                        end_offset=chunk.end_offset,
                        content_hash=chunk.content_hash,
                    )
                    for chunk in chunks
                ]
            )
        if document_event_kind is not None:
            session.flush()
            record_document_change_event(
                session,
                document.id,
                document_event_kind,
                document_version=document.version,
                content_hash=document.content_hash,
            )

        timestamp = utc_now()
        run.document_id = document.id
        run.status = status
        run.error_code = None
        run.error_message = None
        run.finished_at = timestamp
        run.chunks_created = chunks_created
        run.content_hash = content_hash
        run.previous_content_hash = previous_hash
        run.duplicate = duplicate
        if source:
            source.last_ingested_at = timestamp
            source.last_run_status = status
            source.last_run_error_code = None
        session.flush()
        return _snapshot(run)


def get_run(engine: Engine, run_id: str) -> RunSnapshot | None:
    with Session(engine) as session:
        run = session.get(IngestionRun, run_id)
        return _snapshot(run) if run else None
