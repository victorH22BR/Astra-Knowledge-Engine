from __future__ import annotations

from urllib.parse import urlsplit

from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.core.errors import APIError
from app.db.database import Engine
from app.db.models import (
    Chunk,
    Document,
    DocumentChangeEventKind,
    DocumentStatus,
    IngestionRun,
    IngestionStatus,
    Source,
    SourceCategory,
    utc_now,
)
from app.schemas.knowledge import (
    ChunkRead,
    DocumentDetail,
    DocumentSummary,
    IngestionRunRead,
    Page,
    SourceCreate,
    SourceDetail,
    SourceRead,
    SourceUpdate,
)
from app.services.indexing_persistence import schedule_vector_cleanup
from app.services.migration_persistence import record_document_change_event
from app.services.url_security import URLSecurityError, normalize_url, validate_url_syntax


def _page_bounds(limit: int, offset: int) -> None:
    if not 1 <= limit <= 100 or offset < 0:
        raise APIError(422, "validation_error", "Invalid pagination values.")


def _source_read(source: Source) -> SourceRead:
    return SourceRead(
        id=source.id,
        name=source.name,
        url=source.url,
        host=urlsplit(source.url).hostname or "",
        description=source.description,
        category=source.category,
        source_type=source.source_type,
        enabled=source.enabled,
        created_at=source.created_at,
        updated_at=source.updated_at,
        last_ingested_at=source.last_ingested_at,
        last_run_status=source.last_run_status,
        last_run_error_code=source.last_run_error_code,
    )


def _document_summary(document: Document, source_name: str | None) -> DocumentSummary:
    return DocumentSummary(
        id=document.id,
        source_id=document.source_id,
        source_name=source_name,
        original_url=document.original_url,
        title=document.title,
        description=document.description,
        category=document.category,
        retrieved_at=document.retrieved_at,
        status=document.status,
        version=document.version,
        chunk_count=document.chunk_count,
        char_count=document.char_count,
        content_truncated=document.content_truncated,
    )


def create_source(engine: Engine, settings: Settings, payload: SourceCreate) -> SourceRead:
    try:
        validate_url_syntax(payload.url, settings)
        normalized = normalize_url(payload.url, settings)
    except URLSecurityError as exc:
        raise APIError(422, exc.code, str(exc)) from None

    try:
        with Session(engine) as session, session.begin():
            source = Source(
                name=payload.name,
                url=payload.url,
                normalized_url=normalized,
                description=payload.description,
                category=payload.category.value,
                source_type="web_page",
                enabled=True,
            )
            session.add(source)
            session.flush()
            return _source_read(source)
    except IntegrityError:
        raise APIError(409, "duplicate_source", "A source for this URL already exists.") from None


def list_sources(
    engine: Engine,
    *,
    limit: int,
    offset: int,
    category: SourceCategory | None,
    enabled: bool | None,
) -> Page[SourceRead]:
    _page_bounds(limit, offset)
    with Session(engine) as session:
        query = select(Source)
        count_query = select(func.count()).select_from(Source)
        if category is not None:
            query = query.where(Source.category == category.value)
            count_query = count_query.where(Source.category == category.value)
        if enabled is not None:
            query = query.where(Source.enabled == enabled)
            count_query = count_query.where(Source.enabled == enabled)
        total = session.scalar(count_query) or 0
        sources = session.scalars(
            query.order_by(Source.created_at.desc(), Source.id).limit(limit).offset(offset)
        ).all()
        return Page(
            items=[_source_read(source) for source in sources],
            total=total,
            limit=limit,
            offset=offset,
        )


def get_source(engine: Engine, source_id: str) -> SourceDetail:
    with Session(engine) as session:
        source = session.get(Source, source_id)
        if source is None:
            raise APIError(404, "not_found", "Source not found.")
        run = session.scalar(
            select(IngestionRun)
            .where(IngestionRun.source_id == source_id)
            .order_by(IngestionRun.created_at.desc())
            .limit(1)
        )
        return SourceDetail(
            **_source_read(source).model_dump(),
            last_run=IngestionRunRead.model_validate(run) if run else None,
        )


def update_source(engine: Engine, source_id: str, payload: SourceUpdate) -> SourceRead:
    with Session(engine) as session, session.begin():
        source = session.get(Source, source_id)
        if source is None:
            raise APIError(404, "not_found", "Source not found.")
        fields = payload.model_dump(exclude_unset=True)
        for field, value in fields.items():
            if field == "category":
                value = value.value
            setattr(source, field, value)
        source.updated_at = utc_now()
        session.flush()
        return _source_read(source)


def delete_source(engine: Engine, source_id: str, *, delete_documents: bool) -> None:
    with Session(engine) as session, session.begin():
        source = session.get(Source, source_id)
        if source is None:
            raise APIError(404, "not_found", "Source not found.")
        active_run = session.scalar(
            select(IngestionRun)
            .where(
                IngestionRun.source_id == source_id,
                IngestionRun.status.in_(
                    [IngestionStatus.PENDING.value, IngestionStatus.RUNNING.value]
                ),
            )
            .limit(1)
        )
        if active_run:
            raise APIError(
                409,
                "already_running",
                "The source has an ingestion in progress.",
                {"existing_run_id": active_run.id},
            )
        documents = session.scalars(
            select(Document).where(Document.source_id == source_id).order_by(Document.id)
        ).all()
        if delete_documents:
            for document in documents:
                schedule_vector_cleanup(session, document.id)
                record_document_change_event(
                    session,
                    document.id,
                    DocumentChangeEventKind.DELETE,
                    document_version=document.version,
                    content_hash=document.content_hash,
                )
            session.execute(delete(Document).where(Document.source_id == source_id))
        else:
            for document in documents:
                document.source_id = None
                record_document_change_event(
                    session,
                    document.id,
                    DocumentChangeEventKind.METADATA_REFRESH,
                    document_version=document.version,
                    content_hash=document.content_hash,
                )
        session.delete(source)


def get_run_read(engine: Engine, run_id: str) -> IngestionRunRead:
    with Session(engine) as session:
        run = session.get(IngestionRun, run_id)
        if run is None:
            raise APIError(404, "not_found", "Ingestion run not found.")
        return IngestionRunRead.model_validate(run)


def list_runs(
    engine: Engine,
    *,
    limit: int,
    offset: int,
    source_id: str | None,
    status: IngestionStatus | None,
) -> Page[IngestionRunRead]:
    _page_bounds(limit, offset)
    with Session(engine) as session:
        query = select(IngestionRun)
        count_query = select(func.count()).select_from(IngestionRun)
        if source_id is not None:
            query = query.where(IngestionRun.source_id == source_id)
            count_query = count_query.where(IngestionRun.source_id == source_id)
        if status is not None:
            query = query.where(IngestionRun.status == status.value)
            count_query = count_query.where(IngestionRun.status == status.value)
        total = session.scalar(count_query) or 0
        runs = session.scalars(
            query.order_by(IngestionRun.created_at.desc(), IngestionRun.id)
            .limit(limit)
            .offset(offset)
        ).all()
        return Page(
            items=[IngestionRunRead.model_validate(run) for run in runs],
            total=total,
            limit=limit,
            offset=offset,
        )


def _document_query(
    *,
    source_id: str | None = None,
    category: SourceCategory | None = None,
    status: DocumentStatus | None = None,
    title: str | None = None,
):
    query = select(Document, Source.name).outerjoin(Source, Source.id == Document.source_id)
    count_query = select(func.count()).select_from(Document)
    if source_id is not None:
        query = query.where(Document.source_id == source_id)
        count_query = count_query.where(Document.source_id == source_id)
    if category is not None:
        query = query.where(Document.category == category.value)
        count_query = count_query.where(Document.category == category.value)
    if status is not None:
        query = query.where(Document.status == status.value)
        count_query = count_query.where(Document.status == status.value)
    if title:
        query = query.where(Document.title.icontains(title, autoescape=True))
        count_query = count_query.where(Document.title.icontains(title, autoescape=True))
    return query, count_query


def list_documents(
    engine: Engine,
    *,
    limit: int,
    offset: int,
    source_id: str | None,
    category: SourceCategory | None,
    status: DocumentStatus | None,
    title: str | None,
) -> Page[DocumentSummary]:
    _page_bounds(limit, offset)
    with Session(engine) as session:
        query, count_query = _document_query(
            source_id=source_id,
            category=category,
            status=status,
            title=title,
        )
        total = session.scalar(count_query) or 0
        rows = session.execute(
            query.order_by(Document.retrieved_at.desc(), Document.id).limit(limit).offset(offset)
        ).all()
        return Page(
            items=[_document_summary(document, name) for document, name in rows],
            total=total,
            limit=limit,
            offset=offset,
        )


def get_document(engine: Engine, document_id: str) -> DocumentDetail:
    with Session(engine) as session:
        result = session.execute(
            select(Document, Source.name)
            .outerjoin(Source, Source.id == Document.source_id)
            .where(Document.id == document_id)
        ).first()
        if result is None:
            raise APIError(404, "not_found", "Document not found.")
        document, source_name = result
        return DocumentDetail(
            **_document_summary(document, source_name).model_dump(),
            normalized_url=document.normalized_url,
            final_url=document.final_url,
            canonical_url=document.canonical_url,
            published_at=document.published_at,
            content_hash=document.content_hash,
            content=document.content,
            created_at=document.created_at,
            updated_at=document.updated_at,
        )


def list_document_chunks(
    engine: Engine, document_id: str, *, limit: int, offset: int
) -> Page[ChunkRead]:
    _page_bounds(limit, offset)
    with Session(engine) as session:
        if session.get(Document, document_id) is None:
            raise APIError(404, "not_found", "Document not found.")
        total = (
            session.scalar(
                select(func.count()).select_from(Chunk).where(Chunk.document_id == document_id)
            )
            or 0
        )
        chunks = session.scalars(
            select(Chunk)
            .where(Chunk.document_id == document_id)
            .order_by(Chunk.chunk_index)
            .limit(limit)
            .offset(offset)
        ).all()
        return Page(
            items=[ChunkRead.model_validate(chunk) for chunk in chunks],
            total=total,
            limit=limit,
            offset=offset,
        )


def delete_document(engine: Engine, document_id: str) -> None:
    with Session(engine) as session, session.begin():
        document = session.get(Document, document_id)
        if document is None:
            raise APIError(404, "not_found", "Document not found.")
        schedule_vector_cleanup(session, document.id)
        record_document_change_event(
            session,
            document.id,
            DocumentChangeEventKind.DELETE,
            document_version=document.version,
            content_hash=document.content_hash,
        )
        session.delete(document)
