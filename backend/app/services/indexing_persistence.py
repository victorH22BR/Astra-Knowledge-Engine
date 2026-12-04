from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.db.database import Engine
from app.db.models import (
    CollectionLifecycle,
    Document,
    DocumentIndexState,
    DocumentIndexStatus,
    DocumentStatus,
    DocumentVectorWorkClaim,
    IndexingControl,
    IndexingItemStatus,
    IndexingRun,
    IndexingRunItem,
    IndexingRunKind,
    IndexingRunStatus,
    VectorCleanupOutbox,
    VectorWorkOperationState,
    VectorWorkOwnerKind,
    utc_now,
)
from app.db.models import (
    EmbeddingConfiguration as EmbeddingConfigurationRow,
)
from app.services.embedding import EmbeddingConfiguration

BOOTSTRAP_CONFIGURATION_KEY = "bootstrap"


def _latest_bootstrap_attempts(configuration_key: str):
    ranked_attempts = (
        select(
            IndexingRunItem.document_id_snapshot.label("document_id"),
            IndexingRunItem.attempt_number.label("attempt_number"),
            func.row_number()
            .over(
                partition_by=IndexingRunItem.document_id_snapshot,
                order_by=(
                    IndexingRun.created_at.desc(),
                    IndexingRunItem.created_at.desc(),
                    IndexingRunItem.id.desc(),
                ),
            )
            .label("attempt_rank"),
        )
        .join(IndexingRun, IndexingRun.id == IndexingRunItem.run_id)
        .where(
            IndexingRunItem.configuration_key == configuration_key,
            IndexingRunItem.status.in_(
                [IndexingItemStatus.FAILED.value, IndexingItemStatus.INTERRUPTED.value]
            ),
        )
        .subquery()
    )
    return (
        select(ranked_attempts.c.document_id, ranked_attempts.c.attempt_number)
        .where(ranked_attempts.c.attempt_rank == 1)
        .subquery()
    )


class ActiveIndexingRunExists(Exception):
    def __init__(self, run_id: str) -> None:
        self.run_id = run_id
        super().__init__("An indexing operation is already active for this document.")


class MaxAttemptsExceeded(Exception):
    pass


class IndexingDocumentMissing(Exception):
    pass


class IndexingDocumentUnavailable(Exception):
    pass


class ActiveConfigurationExists(Exception):
    def __init__(self, configuration_id: str) -> None:
        self.configuration_id = configuration_id
        super().__init__("An active embedding configuration already exists.")


@dataclass(frozen=True)
class ConfigurationSnapshot:
    configuration_id: str
    collection_name: str
    configuration_json: str
    model_name: str
    model_digest: str
    vector_dimension: int | None
    prefix_strategy: str
    lifecycle_state: str
    last_error_code: str | None
    created_at: object


@dataclass(frozen=True)
class IndexingDocumentHeader:
    id: str
    source_id: str | None
    title: str
    normalized_url: str
    content_hash: str
    version: int
    chunk_count: int
    status: str


@dataclass(frozen=True)
class ChunkSnapshot:
    id: str
    chunk_index: int
    text: str
    content_hash: str


@dataclass(frozen=True)
class ReconcileDocument:
    header: IndexingDocumentHeader
    state_status: str


def _configuration_snapshot(row: EmbeddingConfigurationRow) -> ConfigurationSnapshot:
    return ConfigurationSnapshot(
        configuration_id=row.configuration_id,
        collection_name=row.collection_name,
        configuration_json=row.configuration_json,
        model_name=row.model_name,
        model_digest=row.model_digest,
        vector_dimension=row.vector_dimension,
        prefix_strategy=row.prefix_strategy,
        lifecycle_state=row.lifecycle_state,
        last_error_code=row.last_error_code,
        created_at=row.created_at,
    )


def active_configuration(engine: Engine) -> ConfigurationSnapshot | None:
    with Session(engine) as session:
        control = session.get(IndexingControl, "active")
        if control is None or control.active_configuration_id is None:
            return None
        row = session.get(EmbeddingConfigurationRow, control.active_configuration_id)
        return _configuration_snapshot(row) if row else None


def configuration_for_digest(
    engine: Engine, model_name: str, model_digest: str
) -> ConfigurationSnapshot | None:
    with Session(engine) as session:
        row = session.scalar(
            select(EmbeddingConfigurationRow)
            .where(
                EmbeddingConfigurationRow.model_name == model_name.lower(),
                EmbeddingConfigurationRow.model_digest == model_digest.lower(),
                EmbeddingConfigurationRow.vector_dimension.is_not(None),
            )
            .order_by(EmbeddingConfigurationRow.created_at.desc())
            .limit(1)
        )
        return _configuration_snapshot(row) if row else None


def configuration_by_id(engine: Engine, configuration_id: str) -> ConfigurationSnapshot | None:
    with Session(engine) as session:
        row = session.get(EmbeddingConfigurationRow, configuration_id)
        return _configuration_snapshot(row) if row else None


def registered_configurations(
    engine: Engine, *, include_retired: bool = True
) -> list[ConfigurationSnapshot]:
    with Session(engine) as session:
        query = select(EmbeddingConfigurationRow).order_by(
            EmbeddingConfigurationRow.created_at, EmbeddingConfigurationRow.configuration_id
        )
        if not include_retired:
            query = query.where(
                EmbeddingConfigurationRow.lifecycle_state != CollectionLifecycle.RETIRED.value
            )
        return [_configuration_snapshot(row) for row in session.scalars(query).all()]


def _ensure_configuration(
    session: Session,
    config: EmbeddingConfiguration,
    *,
    lifecycle_state: str,
    error_code: str | None = None,
) -> EmbeddingConfigurationRow:
    row = session.get(EmbeddingConfigurationRow, config.configuration_id)
    if row is None:
        row = EmbeddingConfigurationRow(
            configuration_id=config.configuration_id,
            collection_name=config.collection_name,
            configuration_json=config.configuration_json,
            model_name=config.model_name,
            model_digest=config.model_digest,
            vector_dimension=config.vector_dimension,
            prefix_strategy=config.prefix_strategy,
            lifecycle_state=lifecycle_state,
            last_error_code=error_code,
        )
        session.add(row)
    else:
        row.collection_name = config.collection_name
        row.configuration_json = config.configuration_json
        row.model_name = config.model_name
        row.model_digest = config.model_digest
        row.vector_dimension = config.vector_dimension
        row.prefix_strategy = config.prefix_strategy
        row.lifecycle_state = lifecycle_state
        row.last_error_code = error_code
        row.updated_at = utc_now()
    session.flush()
    return row


def register_building_configuration(
    engine: Engine, config: EmbeddingConfiguration
) -> ConfigurationSnapshot:
    with Session(engine) as session, session.begin():
        row = _ensure_configuration(
            session,
            config,
            lifecycle_state=CollectionLifecycle.BUILDING.value,
        )
        return _configuration_snapshot(row)


def set_configuration_lifecycle(
    engine: Engine,
    configuration_id: str,
    lifecycle_state: str,
    *,
    error_code: str | None = None,
) -> None:
    with Session(engine) as session, session.begin():
        row = session.get(EmbeddingConfigurationRow, configuration_id)
        if row is None:
            return
        row.lifecycle_state = lifecycle_state
        row.last_error_code = error_code
        row.updated_at = utc_now()


def _upsert_document_state(
    session: Session,
    document: Document,
    config: EmbeddingConfiguration,
    *,
    status: str,
    error_code: str | None = None,
    error_message: str | None = None,
) -> DocumentIndexState:
    state = session.get(DocumentIndexState, (document.id, config.configuration_id))
    if state is None:
        state = DocumentIndexState(
            document_id=document.id,
            configuration_id=config.configuration_id,
            model_name=config.model_name,
            model_digest=config.model_digest,
            vector_dimension=config.vector_dimension,
            document_version=document.version,
            content_hash=document.content_hash,
            status=status,
            attempt_count=0,
            error_code=error_code,
            error_message=error_message,
        )
        session.add(state)
    else:
        changed = (
            state.document_version != document.version
            or state.content_hash != document.content_hash
        )
        state.model_name = config.model_name
        state.model_digest = config.model_digest
        state.vector_dimension = config.vector_dimension
        state.document_version = document.version
        state.content_hash = document.content_hash
        if changed:
            state.attempt_count = 0
        state.status = status
        state.error_code = error_code
        state.error_message = error_message
        state.updated_at = utc_now()
    return state


def mark_states_for_document_mutation(session: Session, document: Document) -> None:
    states = session.scalars(
        select(DocumentIndexState).where(DocumentIndexState.document_id == document.id)
    ).all()
    now = utc_now()
    if states:
        for state in states:
            state.document_version = document.version
            state.content_hash = document.content_hash
            state.status = DocumentIndexStatus.OUTDATED.value
            state.attempt_count = 0
            state.error_code = None
            state.error_message = None
            state.updated_at = now
        return
    control = session.get(IndexingControl, "active")
    if control and control.active_configuration_id:
        config = session.get(EmbeddingConfigurationRow, control.active_configuration_id)
        if config and config.vector_dimension is not None:
            session.add(
                DocumentIndexState(
                    document_id=document.id,
                    configuration_id=config.configuration_id,
                    model_name=config.model_name,
                    model_digest=config.model_digest,
                    vector_dimension=config.vector_dimension,
                    document_version=document.version,
                    content_hash=document.content_hash,
                    status=DocumentIndexStatus.PENDING.value,
                    attempt_count=0,
                    updated_at=now,
                )
            )


def activate_initial_configuration(
    engine: Engine,
    config: EmbeddingConfiguration,
    run_id: str,
) -> ConfigurationSnapshot:
    with Session(engine) as session, session.begin():
        control = session.get(IndexingControl, "active")
        if control is None:
            control = IndexingControl(id="active")
            session.add(control)
            session.flush()
        if (
            control.active_configuration_id
            and control.active_configuration_id != config.configuration_id
        ):
            raise ActiveConfigurationExists(control.active_configuration_id)

        row = _ensure_configuration(
            session,
            config,
            lifecycle_state=CollectionLifecycle.ACTIVE.value,
        )
        control.active_configuration_id = config.configuration_id
        control.updated_at = utc_now()
        run = session.get(IndexingRun, run_id)
        if run:
            run.configuration_id = config.configuration_id
        bootstrap_items = session.scalars(
            select(IndexingRunItem).where(
                IndexingRunItem.configuration_key == BOOTSTRAP_CONFIGURATION_KEY,
                IndexingRunItem.status.in_(
                    [IndexingItemStatus.PENDING.value, IndexingItemStatus.PROCESSING.value]
                ),
            )
        ).all()
        for item in bootstrap_items:
            item.configuration_id = config.configuration_id
            item.configuration_key = config.configuration_id
            run = session.get(IndexingRun, item.run_id)
            if run:
                run.configuration_id = config.configuration_id
            document = session.get(Document, item.document_id_snapshot)
            if document:
                _upsert_document_state(
                    session,
                    document,
                    config,
                    status=DocumentIndexStatus.PENDING.value,
                )
        return _configuration_snapshot(row)


def record_configuration_change(
    engine: Engine,
    config: EmbeddingConfiguration,
    run_id: str,
) -> None:
    safe_message = "The embedding model configuration changed. Explicit migration is required."
    with Session(engine) as session, session.begin():
        control = session.get(IndexingControl, "active")
        previous_configuration_id = control.active_configuration_id if control else None
        row = _ensure_configuration(
            session,
            config,
            lifecycle_state=CollectionLifecycle.FAILED.value,
            error_code="embedding_configuration_changed",
        )
        if previous_configuration_id:
            session.execute(
                update(DocumentIndexState)
                .where(
                    DocumentIndexState.configuration_id == previous_configuration_id,
                    DocumentIndexState.status == DocumentIndexStatus.PROCESSING.value,
                )
                .values(
                    status=DocumentIndexStatus.OUTDATED.value,
                    error_code="embedding_configuration_changed",
                    error_message=safe_message,
                    updated_at=utc_now(),
                )
            )
        for document in session.scalars(
            select(Document).where(Document.status == DocumentStatus.READY.value)
        ).all():
            state = _upsert_document_state(
                session,
                document,
                config,
                status=DocumentIndexStatus.OUTDATED.value,
                error_code="embedding_configuration_changed",
                error_message=safe_message,
            )
            state.error_code = "embedding_configuration_changed"
        run = session.get(IndexingRun, run_id)
        if run:
            run.configuration_id = row.configuration_id
            run.status = IndexingRunStatus.FAILED.value
            run.error_code = "embedding_configuration_changed"
            run.error_message = safe_message
            run.finished_at = utc_now()
            for item in run.items:
                item.configuration_id = row.configuration_id
                item.configuration_key = row.configuration_id
                item.status = IndexingItemStatus.FAILED.value
                item.error_code = "embedding_configuration_changed"
                item.error_message = safe_message
                item.finished_at = utc_now()


def read_document_header(engine: Engine, document_id: str) -> IndexingDocumentHeader | None:
    with Session(engine) as session:
        document = session.get(Document, document_id)
        if document is None:
            return None
        return IndexingDocumentHeader(
            id=document.id,
            source_id=document.source_id,
            title=document.title,
            normalized_url=document.normalized_url,
            content_hash=document.content_hash,
            version=document.version,
            chunk_count=document.chunk_count,
            status=document.status,
        )


def load_chunk_page(
    engine: Engine, document_id: str, *, offset: int, limit: int
) -> list[ChunkSnapshot]:
    from app.db.models import Chunk

    with Session(engine) as session:
        rows = session.execute(
            select(Chunk.id, Chunk.chunk_index, Chunk.text, Chunk.content_hash)
            .where(Chunk.document_id == document_id)
            .order_by(Chunk.chunk_index)
            .limit(limit)
            .offset(offset)
        ).all()
        return [
            ChunkSnapshot(
                id=row.id,
                chunk_index=row.chunk_index,
                text=row.text,
                content_hash=row.content_hash,
            )
            for row in rows
        ]


def create_document_run(
    engine: Engine,
    document_id: str,
    *,
    max_attempts: int,
) -> tuple[str, int, str | None]:
    try:
        return _create_document_run_transaction(
            engine,
            document_id,
            max_attempts=max_attempts,
        )
    except IntegrityError:
        with Session(engine) as session:
            control = session.get(IndexingControl, "active")
            config_key = (
                control.active_configuration_id
                if control and control.active_configuration_id
                else BOOTSTRAP_CONFIGURATION_KEY
            )
            active_item = session.scalar(
                select(IndexingRunItem).where(
                    IndexingRunItem.document_id_snapshot == document_id,
                    IndexingRunItem.configuration_key == config_key,
                    IndexingRunItem.status.in_(
                        [IndexingItemStatus.PENDING.value, IndexingItemStatus.PROCESSING.value]
                    ),
                )
            )
            active_run_id = active_item.run_id if active_item else None
        if active_run_id:
            raise ActiveIndexingRunExists(active_run_id) from None
        raise


def _create_document_run_transaction(
    engine: Engine,
    document_id: str,
    *,
    max_attempts: int,
) -> tuple[str, int, str | None]:
    with Session(engine) as session, session.begin():
        document = session.get(Document, document_id)
        if document is None:
            raise IndexingDocumentMissing
        if document.status != DocumentStatus.READY.value:
            raise IndexingDocumentUnavailable
        control = session.get(IndexingControl, "active")
        config_id = control.active_configuration_id if control else None
        config_key = config_id or BOOTSTRAP_CONFIGURATION_KEY
        active_item = session.scalar(
            select(IndexingRunItem).where(
                IndexingRunItem.document_id_snapshot == document_id,
                IndexingRunItem.configuration_key == config_key,
                IndexingRunItem.status.in_(
                    [IndexingItemStatus.PENDING.value, IndexingItemStatus.PROCESSING.value]
                ),
            )
        )
        if active_item:
            raise ActiveIndexingRunExists(active_item.run_id)

        state = session.get(DocumentIndexState, (document_id, config_id)) if config_id else None
        bootstrap_attempt_count = 0
        if state and state.status == DocumentIndexStatus.FAILED.value:
            if state.attempt_count >= max_attempts:
                raise MaxAttemptsExceeded
        elif config_id is None:
            bootstrap_attempts = _latest_bootstrap_attempts(config_key)
            bootstrap_attempt_count = (
                session.scalar(
                    select(bootstrap_attempts.c.attempt_number).where(
                        bootstrap_attempts.c.document_id == document_id
                    )
                )
                or 0
            )
            if bootstrap_attempt_count >= max_attempts:
                raise MaxAttemptsExceeded

        run = IndexingRun(
            kind=IndexingRunKind.DOCUMENT.value,
            status=IndexingRunStatus.PENDING.value,
            configuration_id=config_id,
            selected_documents=1,
        )
        session.add(run)
        session.flush()
        if (
            state
            and state.status == DocumentIndexStatus.INDEXED.value
            and state.document_version == document.version
            and state.content_hash == document.content_hash
        ):
            item = IndexingRunItem(
                run_id=run.id,
                document_id=document.id,
                document_id_snapshot=document.id,
                configuration_id=config_id,
                configuration_key=config_key,
                document_version=document.version,
                content_hash=document.content_hash,
                status=IndexingItemStatus.SKIPPED.value,
                attempt_number=state.attempt_count,
                finished_at=utc_now(),
            )
            run.status = IndexingRunStatus.SUCCEEDED.value
            run.skipped_chunks = document.chunk_count
            run.finished_at = utc_now()
        else:
            item = IndexingRunItem(
                run_id=run.id,
                document_id=document.id,
                document_id_snapshot=document.id,
                configuration_id=config_id,
                configuration_key=config_key,
                document_version=document.version,
                content_hash=document.content_hash,
                status=IndexingItemStatus.PENDING.value,
                attempt_number=(state.attempt_count + 1 if state else bootstrap_attempt_count + 1),
            )
        session.add(item)
        return run.id, run.selected_documents, None


def create_batch_run(
    engine: Engine,
    *,
    limit: int,
    max_attempts: int,
) -> tuple[str, int, str | None]:
    with Session(engine) as session, session.begin():
        control = session.get(IndexingControl, "active")
        config_id = control.active_configuration_id if control else None
        config_key = config_id or BOOTSTRAP_CONFIGURATION_KEY
        query = select(Document).where(Document.status == DocumentStatus.READY.value)
        if config_id:
            state_join = and_(
                DocumentIndexState.document_id == Document.id,
                DocumentIndexState.configuration_id == config_id,
            )
            query = query.outerjoin(DocumentIndexState, state_join).where(
                or_(
                    DocumentIndexState.document_id.is_(None),
                    DocumentIndexState.status.in_(
                        [
                            DocumentIndexStatus.PENDING.value,
                            DocumentIndexStatus.OUTDATED.value,
                        ]
                    ),
                    and_(
                        DocumentIndexState.status == DocumentIndexStatus.FAILED.value,
                        DocumentIndexState.attempt_count < max_attempts,
                    ),
                    DocumentIndexState.document_version != Document.version,
                    DocumentIndexState.content_hash != Document.content_hash,
                )
            )
        else:
            bootstrap_attempts = _latest_bootstrap_attempts(config_key)
            query = query.outerjoin(
                bootstrap_attempts,
                bootstrap_attempts.c.document_id == Document.id,
            ).where(
                or_(
                    bootstrap_attempts.c.attempt_number.is_(None),
                    bootstrap_attempts.c.attempt_number < max_attempts,
                )
            )
        active_documents = select(IndexingRunItem.document_id_snapshot).where(
            IndexingRunItem.configuration_key == config_key,
            IndexingRunItem.status.in_(
                [IndexingItemStatus.PENDING.value, IndexingItemStatus.PROCESSING.value]
            ),
        )
        documents = session.scalars(
            query.where(Document.id.not_in(active_documents))
            .order_by(Document.created_at, Document.id)
            .limit(limit)
        ).all()
        run = IndexingRun(
            kind=IndexingRunKind.BATCH.value,
            status=(
                IndexingRunStatus.PENDING.value if documents else IndexingRunStatus.SUCCEEDED.value
            ),
            configuration_id=config_id,
            selected_documents=len(documents),
            finished_at=None if documents else utc_now(),
        )
        session.add(run)
        session.flush()
        for document in documents:
            state = session.get(DocumentIndexState, (document.id, config_id)) if config_id else None
            bootstrap_attempt_count = 0
            if config_id is None:
                bootstrap_attempts = _latest_bootstrap_attempts(config_key)
                bootstrap_attempt_count = (
                    session.scalar(
                        select(bootstrap_attempts.c.attempt_number).where(
                            bootstrap_attempts.c.document_id == document.id
                        )
                    )
                    or 0
                )
            session.add(
                IndexingRunItem(
                    run_id=run.id,
                    document_id=document.id,
                    document_id_snapshot=document.id,
                    configuration_id=config_id,
                    configuration_key=config_key,
                    document_version=document.version,
                    content_hash=document.content_hash,
                    status=IndexingItemStatus.PENDING.value,
                    attempt_number=(
                        state.attempt_count + 1 if state else bootstrap_attempt_count + 1
                    ),
                )
            )
        return run.id, len(documents), None


def create_retry_run(
    engine: Engine,
    *,
    limit: int,
    max_attempts: int,
    reset_attempts: bool,
) -> tuple[str, int, str | None]:
    with Session(engine) as session, session.begin():
        control = session.get(IndexingControl, "active")
        config_id = control.active_configuration_id if control else None
        if config_id is None:
            config_key = BOOTSTRAP_CONFIGURATION_KEY
            attempts = _latest_bootstrap_attempts(config_key)
            active_documents = select(IndexingRunItem.document_id_snapshot).where(
                IndexingRunItem.configuration_key == config_key,
                IndexingRunItem.status.in_(
                    [IndexingItemStatus.PENDING.value, IndexingItemStatus.PROCESSING.value]
                ),
            )
            candidates = session.execute(
                select(Document, attempts.c.attempt_number)
                .join(attempts, attempts.c.document_id == Document.id)
                .where(
                    Document.status == DocumentStatus.READY.value,
                    Document.id.not_in(active_documents),
                    or_(reset_attempts, attempts.c.attempt_number < max_attempts),
                )
                .order_by(Document.id)
                .limit(limit)
            ).all()
            run = IndexingRun(
                kind=IndexingRunKind.RETRY.value,
                status=(
                    IndexingRunStatus.PENDING.value
                    if candidates
                    else IndexingRunStatus.SUCCEEDED.value
                ),
                selected_documents=len(candidates),
                reset_attempts_requested=reset_attempts,
                finished_at=None if candidates else utc_now(),
            )
            session.add(run)
            session.flush()
            for document, previous_attempt in candidates:
                session.add(
                    IndexingRunItem(
                        run_id=run.id,
                        document_id=document.id,
                        document_id_snapshot=document.id,
                        configuration_key=config_key,
                        document_version=document.version,
                        content_hash=document.content_hash,
                        status=IndexingItemStatus.PENDING.value,
                        attempt_number=1 if reset_attempts else previous_attempt + 1,
                    )
                )
            return run.id, len(candidates), None

        states = session.scalars(
            select(DocumentIndexState)
            .join(Document, Document.id == DocumentIndexState.document_id)
            .where(
                DocumentIndexState.configuration_id == config_id,
                Document.status == DocumentStatus.READY.value,
                DocumentIndexState.status == DocumentIndexStatus.FAILED.value,
                or_(reset_attempts, DocumentIndexState.attempt_count < max_attempts),
            )
            .order_by(DocumentIndexState.updated_at, DocumentIndexState.document_id)
            .limit(limit)
        ).all()
        active_items = set(
            session.scalars(
                select(IndexingRunItem.document_id_snapshot).where(
                    IndexingRunItem.configuration_key == config_id,
                    IndexingRunItem.status.in_(
                        [IndexingItemStatus.PENDING.value, IndexingItemStatus.PROCESSING.value]
                    ),
                )
            ).all()
        )
        states = [state for state in states if state.document_id not in active_items]
        run = IndexingRun(
            kind=IndexingRunKind.RETRY.value,
            status=(
                IndexingRunStatus.PENDING.value if states else IndexingRunStatus.SUCCEEDED.value
            ),
            configuration_id=config_id,
            selected_documents=len(states),
            reset_attempts_requested=reset_attempts,
            finished_at=None if states else utc_now(),
        )
        session.add(run)
        session.flush()
        for state in states:
            document = session.get(Document, state.document_id)
            if document is None:
                continue
            if reset_attempts:
                state.attempt_count = 0
            session.add(
                IndexingRunItem(
                    run_id=run.id,
                    document_id=document.id,
                    document_id_snapshot=document.id,
                    configuration_id=config_id,
                    configuration_key=config_id,
                    document_version=document.version,
                    content_hash=document.content_hash,
                    status=IndexingItemStatus.PENDING.value,
                    attempt_number=state.attempt_count + 1,
                )
            )
        return run.id, len(states), None


def run_item_ids(engine: Engine, run_id: str) -> list[str]:
    with Session(engine) as session:
        return session.scalars(
            select(IndexingRunItem.id)
            .where(
                IndexingRunItem.run_id == run_id,
                IndexingRunItem.status == IndexingItemStatus.PENDING.value,
            )
            .order_by(IndexingRunItem.created_at, IndexingRunItem.id)
        ).all()


def start_index_item(
    engine: Engine, item_id: str, config: EmbeddingConfiguration
) -> IndexingDocumentHeader | None:
    with Session(engine) as session, session.begin():
        item = session.get(IndexingRunItem, item_id)
        if item is None or item.status != IndexingItemStatus.PENDING.value:
            return None
        document = session.get(Document, item.document_id_snapshot)
        run = session.get(IndexingRun, item.run_id)
        if run is None:
            return None
        run.status = IndexingRunStatus.PROCESSING.value
        run.started_at = run.started_at or utc_now()
        run.configuration_id = config.configuration_id
        item.configuration_id = config.configuration_id
        item.configuration_key = config.configuration_id
        item.started_at = utc_now()
        if document is None or document.status != DocumentStatus.READY.value:
            item.status = IndexingItemStatus.SKIPPED.value
            item.finished_at = utc_now()
            run.skipped_chunks += 1
            return None

        item.document_id = document.id
        item.document_version = document.version
        item.content_hash = document.content_hash
        item.status = IndexingItemStatus.PROCESSING.value
        state = _upsert_document_state(
            session,
            document,
            config,
            status=DocumentIndexStatus.PROCESSING.value,
        )
        state.attempt_count = max(state.attempt_count, item.attempt_number)
        state.last_run_id = run.id
        state.updated_at = utc_now()
        return IndexingDocumentHeader(
            id=document.id,
            source_id=document.source_id,
            title=document.title,
            normalized_url=document.normalized_url,
            content_hash=document.content_hash,
            version=document.version,
            chunk_count=document.chunk_count,
            status=document.status,
        )


def record_chunk_progress(
    engine: Engine,
    run_id: str,
    *,
    generated: int = 0,
    reused: int = 0,
    indexed: int = 0,
    skipped: int = 0,
    failed: int = 0,
) -> None:
    with Session(engine) as session, session.begin():
        run = session.get(IndexingRun, run_id)
        if run is None:
            return
        run.generated_chunks += generated
        run.reused_chunks += reused
        run.indexed_chunks += indexed
        run.skipped_chunks += skipped
        run.failed_chunks += failed


def record_item_failure(
    engine: Engine,
    item_id: str,
    config: EmbeddingConfiguration,
    code: str,
    message: str,
    *,
    failed_chunks: int,
) -> None:
    with Session(engine) as session, session.begin():
        item = session.get(IndexingRunItem, item_id)
        if item is None:
            return
        item.status = IndexingItemStatus.FAILED.value
        item.error_code = code
        item.error_message = message[:300]
        item.finished_at = utc_now()
        run = session.get(IndexingRun, item.run_id)
        if run:
            run.failed_chunks += failed_chunks
            run.error_code = run.error_code or code
            run.error_message = run.error_message or message[:300]
        document = session.get(Document, item.document_id_snapshot)
        if document and document.status == DocumentStatus.READY.value:
            if (
                document.version != item.document_version
                or document.content_hash != item.content_hash
            ):
                state = _upsert_document_state(
                    session,
                    document,
                    config,
                    status=DocumentIndexStatus.OUTDATED.value,
                )
                state.last_run_id = item.run_id
                state.updated_at = utc_now()
                item.status = IndexingItemStatus.OUTDATED.value
                item.error_code = None
                item.error_message = None
                return
            state = _upsert_document_state(
                session,
                document,
                config,
                status=DocumentIndexStatus.FAILED.value,
                error_code=code,
                error_message=message[:300],
            )
            state.attempt_count = max(state.attempt_count, item.attempt_number)
            state.last_run_id = item.run_id
            state.updated_at = utc_now()


def mark_item_outdated(
    engine: Engine,
    item_id: str,
    config: EmbeddingConfiguration,
    *,
    failed_chunks: int = 0,
) -> None:
    with Session(engine) as session, session.begin():
        item = session.get(IndexingRunItem, item_id)
        if item is None:
            return
        document = session.get(Document, item.document_id_snapshot)
        item.status = IndexingItemStatus.OUTDATED.value
        item.finished_at = utc_now()
        run = session.get(IndexingRun, item.run_id)
        if run:
            run.skipped_chunks += max(0, failed_chunks)
        if document:
            state = _upsert_document_state(
                session,
                document,
                config,
                status=DocumentIndexStatus.OUTDATED.value,
            )
            state.last_run_id = item.run_id
            state.updated_at = utc_now()


def mark_item_indexed(
    engine: Engine,
    item_id: str,
    config: EmbeddingConfiguration,
    expected_version: int,
    expected_hash: str,
    indexed_at,
) -> bool:
    with Session(engine) as session, session.begin():
        item = session.get(IndexingRunItem, item_id)
        if item is None:
            return False
        document_is_current = (
            select(Document.id)
            .where(
                Document.id == item.document_id_snapshot,
                Document.version == expected_version,
                Document.content_hash == expected_hash,
                Document.status == DocumentStatus.READY.value,
            )
            .exists()
        )
        result = session.execute(
            update(DocumentIndexState)
            .where(
                DocumentIndexState.document_id == item.document_id_snapshot,
                DocumentIndexState.configuration_id == config.configuration_id,
                DocumentIndexState.document_version == expected_version,
                DocumentIndexState.content_hash == expected_hash,
                DocumentIndexState.status == DocumentIndexStatus.PROCESSING.value,
                document_is_current,
            )
            .values(
                status=DocumentIndexStatus.INDEXED.value,
                last_indexed_at=indexed_at,
                error_code=None,
                error_message=None,
                updated_at=utc_now(),
            )
        )
        if result.rowcount == 1:
            item.status = IndexingItemStatus.INDEXED.value
            item.finished_at = utc_now()
            return True

        document = session.get(Document, item.document_id_snapshot)
        item.status = (
            IndexingItemStatus.OUTDATED.value if document else IndexingItemStatus.SKIPPED.value
        )
        item.finished_at = utc_now()
        if document:
            state = _upsert_document_state(
                session,
                document,
                config,
                status=DocumentIndexStatus.OUTDATED.value,
            )
            state.last_run_id = item.run_id
        return False


def finish_run(engine: Engine, run_id: str) -> None:
    with Session(engine) as session, session.begin():
        run = session.get(IndexingRun, run_id)
        if run is None or run.status in {
            IndexingRunStatus.FAILED.value,
            IndexingRunStatus.INTERRUPTED.value,
        }:
            return
        active_count = session.scalar(
            select(func.count())
            .select_from(IndexingRunItem)
            .where(
                IndexingRunItem.run_id == run_id,
                IndexingRunItem.status.in_(
                    [IndexingItemStatus.PENDING.value, IndexingItemStatus.PROCESSING.value]
                ),
            )
        )
        if active_count:
            return
        failed_count = session.scalar(
            select(func.count())
            .select_from(IndexingRunItem)
            .where(
                IndexingRunItem.run_id == run_id,
                IndexingRunItem.status.in_(
                    [IndexingItemStatus.FAILED.value, IndexingItemStatus.INTERRUPTED.value]
                ),
            )
        )
        run.status = (
            IndexingRunStatus.FAILED.value if failed_count else IndexingRunStatus.SUCCEEDED.value
        )
        run.finished_at = utc_now()


def mark_global_run_failed(engine: Engine, run_id: str, code: str, message: str) -> None:
    with Session(engine) as session, session.begin():
        run = session.get(IndexingRun, run_id)
        if run is None:
            return
        run.status = IndexingRunStatus.FAILED.value
        run.error_code = code
        run.error_message = message[:300]
        run.finished_at = utc_now()
        for item in run.items:
            if item.status in {
                IndexingItemStatus.PENDING.value,
                IndexingItemStatus.PROCESSING.value,
            }:
                item.status = IndexingItemStatus.FAILED.value
                item.error_code = code
                item.error_message = message[:300]
                item.finished_at = utc_now()


def recover_interrupted_indexing(engine: Engine) -> int:
    with Session(engine) as session, session.begin():
        runs = session.scalars(
            select(IndexingRun).where(
                IndexingRun.status.in_(
                    [IndexingRunStatus.PENDING.value, IndexingRunStatus.PROCESSING.value]
                )
            )
        ).all()
        now = utc_now()
        for run in runs:
            run.status = IndexingRunStatus.INTERRUPTED.value
            run.error_code = "interrupted"
            run.error_message = "Indexing stopped before completion."
            run.finished_at = now
            for item in run.items:
                if item.status in {
                    IndexingItemStatus.PENDING.value,
                    IndexingItemStatus.PROCESSING.value,
                }:
                    item.status = IndexingItemStatus.INTERRUPTED.value
                    item.error_code = "interrupted"
                    item.error_message = "Indexing stopped before completion."
                    item.finished_at = now
                    state = session.get(
                        DocumentIndexState,
                        (item.document_id_snapshot, item.configuration_id),
                    )
                    if state and state.status == DocumentIndexStatus.PROCESSING.value:
                        state.status = DocumentIndexStatus.FAILED.value
                        state.error_code = "interrupted"
                        state.error_message = "Indexing stopped before completion."
                        state.updated_at = now
        return len(runs)


def schedule_vector_cleanup(session: Session, document_id: str) -> None:
    pending = session.scalar(
        select(VectorCleanupOutbox.id).where(
            VectorCleanupOutbox.document_id_snapshot == document_id,
            VectorCleanupOutbox.processed_at.is_(None),
        )
    )
    if pending is None:
        session.add(
            VectorCleanupOutbox(
                document_id_snapshot=document_id,
                attempt_count=0,
                next_attempt_at=utc_now(),
            )
        )


@dataclass(frozen=True)
class CleanupWork:
    id: str
    document_id: str


def due_cleanup_work(engine: Engine, *, limit: int = 25) -> list[CleanupWork]:
    with Session(engine) as session:
        active_items = select(IndexingRunItem.document_id_snapshot).where(
            IndexingRunItem.status.in_(
                [IndexingItemStatus.PENDING.value, IndexingItemStatus.PROCESSING.value]
            )
        )
        rows = session.scalars(
            select(VectorCleanupOutbox)
            .where(
                VectorCleanupOutbox.processed_at.is_(None),
                VectorCleanupOutbox.next_attempt_at <= utc_now(),
                VectorCleanupOutbox.document_id_snapshot.not_in(active_items),
            )
            .order_by(VectorCleanupOutbox.created_at, VectorCleanupOutbox.id)
            .limit(limit)
        ).all()
        return [CleanupWork(id=row.id, document_id=row.document_id_snapshot) for row in rows]


def complete_cleanup(
    engine: Engine,
    outbox_id: str,
    *,
    expected_owner_id: str,
    expected_fencing_token: int,
) -> bool:
    with Session(engine) as session, session.begin():
        current_time = utc_now()
        valid_claim = (
            select(DocumentVectorWorkClaim.document_id_snapshot)
            .where(
                DocumentVectorWorkClaim.document_id_snapshot
                == VectorCleanupOutbox.document_id_snapshot,
                DocumentVectorWorkClaim.owner_kind == VectorWorkOwnerKind.OUTBOX.value,
                DocumentVectorWorkClaim.owner_id == expected_owner_id,
                DocumentVectorWorkClaim.fencing_token == expected_fencing_token,
                DocumentVectorWorkClaim.lease_expires_at > current_time,
                DocumentVectorWorkClaim.operation_state == VectorWorkOperationState.IDLE.value,
                DocumentVectorWorkClaim.operation_kind.is_(None),
            )
            .exists()
        )
        result = session.execute(
            update(VectorCleanupOutbox)
            .where(
                VectorCleanupOutbox.id == outbox_id,
                VectorCleanupOutbox.processed_at.is_(None),
                valid_claim,
            )
            .values(
                processed_at=current_time,
                last_attempt_at=current_time,
                last_error_code=None,
                last_error_message=None,
            )
        )
        return bool(result.rowcount == 1)


def fail_cleanup(engine: Engine, outbox_id: str, code: str, message: str) -> None:
    with Session(engine) as session, session.begin():
        row = session.get(VectorCleanupOutbox, outbox_id)
        if row is None or row.processed_at is not None:
            return
        now = utc_now()
        row.attempt_count += 1
        row.last_attempt_at = now
        row.last_error_code = code
        row.last_error_message = message[:300]
        row.next_attempt_at = now + timedelta(seconds=min(300, 2 ** min(row.attempt_count, 8)))


def global_indexing_counts(engine: Engine, configuration_id: str | None) -> dict[str, int]:
    with Session(engine) as session:
        total_eligible = (
            session.scalar(
                select(func.count()).select_from(Document).where(Document.status == "ready")
            )
            or 0
        )
        if configuration_id is None:
            return {
                "total_eligible": total_eligible,
                "indexed": 0,
                "pending": total_eligible,
                "outdated": 0,
                "failed": 0,
                "processing": 0,
            }
        state_matches_document = and_(
            DocumentIndexState.document_version == Document.version,
            DocumentIndexState.content_hash == Document.content_hash,
        )

        def count_where(condition) -> int:
            return (
                session.scalar(
                    select(func.count())
                    .select_from(Document)
                    .outerjoin(
                        DocumentIndexState,
                        and_(
                            DocumentIndexState.document_id == Document.id,
                            DocumentIndexState.configuration_id == configuration_id,
                        ),
                    )
                    .where(Document.status == DocumentStatus.READY.value, condition)
                )
                or 0
            )

        indexed = count_where(
            and_(
                DocumentIndexState.status == DocumentIndexStatus.INDEXED.value,
                state_matches_document,
            )
        )
        pending = count_where(
            or_(
                DocumentIndexState.document_id.is_(None),
                and_(
                    DocumentIndexState.status == DocumentIndexStatus.PENDING.value,
                    state_matches_document,
                ),
            )
        )
        outdated = count_where(
            or_(
                DocumentIndexState.status == DocumentIndexStatus.OUTDATED.value,
                and_(
                    DocumentIndexState.document_id.is_not(None),
                    ~state_matches_document,
                ),
            )
        )
        failed = count_where(
            and_(
                DocumentIndexState.status == DocumentIndexStatus.FAILED.value,
                state_matches_document,
            )
        )
        processing = count_where(
            and_(
                DocumentIndexState.status == DocumentIndexStatus.PROCESSING.value,
                state_matches_document,
            )
        )
        return {
            "total_eligible": total_eligible,
            "indexed": indexed,
            "pending": pending,
            "outdated": outdated,
            "failed": failed,
            "processing": processing,
        }


def cleanup_counts(engine: Engine) -> dict[str, int]:
    with Session(engine) as session:
        pending = session.scalar(
            select(func.count())
            .select_from(VectorCleanupOutbox)
            .where(VectorCleanupOutbox.processed_at.is_(None))
        )
        failed = session.scalar(
            select(func.count())
            .select_from(VectorCleanupOutbox)
            .where(
                VectorCleanupOutbox.processed_at.is_(None),
                VectorCleanupOutbox.last_error_code.is_not(None),
            )
        )
        return {"pending_cleanup": pending or 0, "cleanup_failures": failed or 0}


def get_indexing_run(engine: Engine, run_id: str) -> dict[str, object] | None:
    with Session(engine) as session:
        run = session.get(IndexingRun, run_id)
        if run is None:
            return None
        return {
            "id": run.id,
            "kind": run.kind,
            "status": run.status,
            "configuration_id": run.configuration_id,
            "selected_documents": run.selected_documents,
            "generated_chunks": run.generated_chunks,
            "reused_chunks": run.reused_chunks,
            "skipped_chunks": run.skipped_chunks,
            "indexed_chunks": run.indexed_chunks,
            "failed_chunks": run.failed_chunks,
            "reset_attempts_requested": run.reset_attempts_requested,
            "error_code": run.error_code,
            "error_message": run.error_message,
            "created_at": run.created_at,
            "started_at": run.started_at,
            "finished_at": run.finished_at,
            "items": [
                {
                    "id": item.id,
                    "document_id": item.document_id_snapshot,
                    "configuration_id": item.configuration_id,
                    "document_version": item.document_version,
                    "content_hash": item.content_hash,
                    "status": item.status,
                    "attempt_number": item.attempt_number,
                    "error_code": item.error_code,
                    "error_message": item.error_message,
                    "created_at": item.created_at,
                    "started_at": item.started_at,
                    "finished_at": item.finished_at,
                }
                for item in run.items
            ],
        }


def indexing_state_rows(engine: Engine, configuration_id: str) -> list[dict[str, object]]:
    with Session(engine) as session:
        rows = session.scalars(
            select(DocumentIndexState).where(
                DocumentIndexState.configuration_id == configuration_id
            )
        ).all()
        return [
            {
                "document_id": row.document_id,
                "document_version": row.document_version,
                "content_hash": row.content_hash,
                "status": row.status,
                "attempt_count": row.attempt_count,
            }
            for row in rows
        ]


def create_reconcile_run(engine: Engine, configuration_id: str | None) -> str:
    with Session(engine) as session, session.begin():
        run = IndexingRun(
            kind=IndexingRunKind.RECONCILE.value,
            status=IndexingRunStatus.PROCESSING.value,
            configuration_id=configuration_id,
            started_at=utc_now(),
        )
        session.add(run)
        session.flush()
        return run.id


def finish_reconcile_run(
    engine: Engine,
    run_id: str,
    *,
    failed: bool = False,
    code: str | None = None,
    message: str | None = None,
) -> None:
    with Session(engine) as session, session.begin():
        run = session.get(IndexingRun, run_id)
        if run is None:
            return
        run.status = IndexingRunStatus.FAILED.value if failed else IndexingRunStatus.SUCCEEDED.value
        run.error_code = code
        run.error_message = message[:300] if message else None
        run.finished_at = utc_now()


def reconciliation_documents(
    engine: Engine,
    configuration_id: str,
    *,
    after_id: str | None,
    limit: int,
) -> list[ReconcileDocument]:
    with Session(engine) as session:
        query = (
            select(Document, DocumentIndexState.status)
            .join(
                DocumentIndexState,
                and_(
                    DocumentIndexState.document_id == Document.id,
                    DocumentIndexState.configuration_id == configuration_id,
                ),
            )
            .where(
                Document.status == DocumentStatus.READY.value,
                DocumentIndexState.status == DocumentIndexStatus.INDEXED.value,
            )
        )
        if after_id:
            query = query.where(Document.id > after_id)
        query = query.order_by(Document.id).limit(limit)
        rows = session.execute(query).all()
        return [
            ReconcileDocument(
                header=IndexingDocumentHeader(
                    id=document.id,
                    source_id=document.source_id,
                    title=document.title,
                    normalized_url=document.normalized_url,
                    content_hash=document.content_hash,
                    version=document.version,
                    chunk_count=document.chunk_count,
                    status=document.status,
                ),
                state_status=state_status,
            )
            for document, state_status in rows
        ]


def lookup_document_versions(engine: Engine, document_ids: list[str]) -> dict[str, tuple[str, int]]:
    if not document_ids:
        return {}
    with Session(engine) as session:
        rows = session.execute(
            select(Document.id, Document.status, Document.version).where(
                Document.id.in_(document_ids)
            )
        ).all()
        return {row.id: (row.status, row.version) for row in rows}


def mark_reconcile_missing_vectors(
    engine: Engine,
    document_id: str,
    configuration_id: str,
    run_id: str,
) -> bool:
    with Session(engine) as session, session.begin():
        state = session.get(DocumentIndexState, (document_id, configuration_id))
        document = session.get(Document, document_id)
        if (
            state is None
            or document is None
            or document.status != DocumentStatus.READY.value
            or state.document_version != document.version
            or state.content_hash != document.content_hash
        ):
            return False
        state.status = DocumentIndexStatus.OUTDATED.value
        state.last_run_id = run_id
        state.error_code = None
        state.error_message = None
        state.updated_at = utc_now()
        return True
