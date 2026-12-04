import asyncio
import hashlib
import threading
from datetime import UTC, datetime

import pytest
from qdrant_client import QdrantClient, models
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

import app.services.indexing as indexing_service
import app.services.migration_snapshot as migration_snapshot
from app.db.database import create_database_engine, initialize_database
from app.db.models import (
    Chunk,
    Document,
    DocumentChangeEvent,
    DocumentChangeEventKind,
    DocumentIndexState,
    DocumentIndexStatus,
    DocumentVectorWorkClaim,
    IndexingControl,
    Source,
    VectorCleanupOutbox,
    VectorWorkOperationKind,
    VectorWorkOperationState,
    VectorWorkOwnerKind,
)
from app.services.embedding import (
    DIMENSION_PROBE,
    EmbeddingError,
    ModelDigest,
    create_embedding_configuration,
)
from app.services.indexing import IndexingManager, IndexingServiceError
from app.services.indexing_persistence import (
    activate_initial_configuration,
    active_configuration,
    load_chunk_page,
    read_document_header,
    register_building_configuration,
)
from app.services.knowledge import delete_document
from app.services.migration_persistence import (
    MigrationLeaseLost,
    VectorWorkDocumentChanged,
    acquire_vector_work_claim,
    create_embedding_migration,
    get_embedding_migration,
    get_vector_work_claim,
    list_embedding_migration_items,
    mark_vector_work_in_flight,
    record_document_change_event,
)
from app.services.migration_snapshot import MigrationSnapshotWorker
from app.services.qdrant_index import QdrantIndexError, QdrantIndexService

SOURCE_DIGEST = "a" * 64
TARGET_DIGEST = "b" * 64


class FakeEmbeddingClient:
    def __init__(
        self,
        *,
        digest: str = TARGET_DIGEST,
        dimension: int = 3,
        model_name: str = "target-model",
        on_document_embed=None,
    ) -> None:
        self.digest = digest
        self.dimension = dimension
        self.model_name = model_name
        self.on_document_embed = on_document_embed
        self.embed_calls: list[tuple[str | None, list[str]]] = []
        self.digest_overrides: list[str] = []

    async def get_model_digest(
        self,
        *,
        force_refresh: bool = False,
        model_name: str | None = None,
    ) -> ModelDigest:
        del force_refresh
        if self.digest_overrides:
            digest = self.digest_overrides.pop(0)
        else:
            digest = self.digest
        return ModelDigest(model_name or self.model_name, digest)

    async def embed(
        self,
        inputs,
        *,
        document_prefix: str,
        expected_dimension: int | None = None,
        model_name: str | None = None,
    ):
        self.embed_calls.append((model_name, list(inputs)))
        if self.on_document_embed and inputs != [DIMENSION_PROBE]:
            self.on_document_embed()
        dimension = self.dimension if expected_dimension is None else expected_dimension
        return [[float(index + 1) for index in range(dimension)] for _ in inputs]


@pytest.fixture
def engine(tmp_path):
    value = create_database_engine(f"sqlite:///{tmp_path / 'migration-snapshot.db'}")
    initialize_database(value)
    yield value
    value.dispose()


def _activate_source_configuration(engine):
    config = create_embedding_configuration("source-model", SOURCE_DIGEST, 3)
    register_building_configuration(engine, config)
    activate_initial_configuration(engine, config, "bootstrap-run")
    return config


def _insert_document(
    engine, document_id: str, text: str, *, status: str = "ready", source_id: str | None = None
) -> tuple[str, str]:
    content_hash = hashlib.sha256(text.encode()).hexdigest()
    chunk_id = f"chunk-{document_id}"
    now = datetime.now(UTC)
    with Session(engine) as session, session.begin():
        session.add(
            Document(
                id=document_id,
                source_id=source_id,
                original_url=f"https://example.test/{document_id}",
                normalized_url=f"https://example.test/{document_id}",
                final_url=f"https://example.test/{document_id}",
                title=document_id,
                content=text,
                content_truncated=False,
                category="other",
                retrieved_at=now,
                content_hash=content_hash,
                status=status,
                version=1,
                chunk_count=1,
                char_count=len(text),
            )
        )
        session.add(
            Chunk(
                id=chunk_id,
                document_id=document_id,
                chunk_index=0,
                text=text,
                char_count=len(text),
                token_estimate=1,
                heading_path="",
                start_offset=0,
                end_offset=len(text),
                content_hash=content_hash,
            )
        )
    return chunk_id, content_hash


def _update_document(
    engine,
    document_id: str,
    text: str,
    version: int,
    *,
    sequence: int | None = None,
) -> str:
    content_hash = hashlib.sha256(text.encode()).hexdigest()
    with Session(engine) as session, session.begin():
        document = session.get(Document, document_id)
        document.content = text
        document.version = version
        document.content_hash = content_hash
        document.char_count = len(text)
        chunk = session.scalar(select(Chunk).where(Chunk.document_id == document_id))
        chunk.text = text
        chunk.content_hash = content_hash
        chunk.char_count = len(text)
        chunk.end_offset = len(text)
        if sequence is None:
            record_document_change_event(
                session,
                document_id,
                DocumentChangeEventKind.UPSERT,
                document_version=version,
                content_hash=content_hash,
            )
        else:
            session.add(
                DocumentChangeEvent(
                    sequence=sequence,
                    document_id_snapshot=document_id,
                    event_kind=DocumentChangeEventKind.UPSERT.value,
                    document_version=version,
                    content_hash=content_hash,
                )
            )
    return content_hash


def _worker(engine, settings, *, embedding=None, qdrant=None, page_size=100):
    service = qdrant or QdrantIndexService(
        settings,
        client=QdrantClient(":memory:"),
    )
    return (
        MigrationSnapshotWorker(
            engine,
            settings,
            embedding_client=embedding or FakeEmbeddingClient(),
            qdrant_service=service,
            snapshot_page_size=page_size,
        ),
        service,
    )


def _count_points(qdrant, collection_name: str) -> int:
    return qdrant.client.count(collection_name=collection_name, exact=True).count


@pytest.mark.asyncio
async def test_snapshot_worker_prepares_distinct_target_and_indexes_verified_items(
    engine, settings
):
    source = _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha text")
    _insert_document(engine, "doc-b", "bravo text")
    _insert_document(engine, "doc-ineligible", "unavailable text", status="failed")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    await qdrant.ensure_bootstrap_collection(source)
    header = read_document_header(engine, "doc-a")
    chunks = load_chunk_page(engine, "doc-a", offset=0, limit=1)
    assert header is not None
    await qdrant.upsert_and_verify(
        source, header, chunks, [[1.0, 2.0, 3.0]], datetime.now(UTC).isoformat()
    )
    migration = create_embedding_migration(engine, "target-model")
    embedding = FakeEmbeddingClient()
    worker = MigrationSnapshotWorker(
        engine,
        settings,
        embedding_client=embedding,
        qdrant_service=qdrant,
        snapshot_page_size=1,
    )

    try:
        result = await worker.run_snapshot(migration.id, "snapshot-worker")
        target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)

        assert result.state == "snapshot_indexing"
        assert result.snapshot_complete is True
        assert result.snapshot_items_total == result.snapshot_items_done == 2
        assert result.snapshot_high_water_sequence == 0
        assert result.target_configuration_id == target.configuration_id
        assert result.frozen_target_configuration_json == target.configuration_json
        assert await qdrant.collection_exists(target.collection_name)
        assert _count_points(qdrant, source.collection_name) == 1
        assert _count_points(qdrant, target.collection_name) == 2
        document_inputs = [
            text
            for model_name, batch in embedding.embed_calls
            if batch != [DIMENSION_PROBE]
            for text in batch
        ]
        assert set(document_inputs) == {"alpha text", "bravo text"}
        assert all(
            model_name == "target-model"
            for model_name, batch in embedding.embed_calls
            if batch != [DIMENSION_PROBE]
        )
        with Session(engine) as session:
            assert (
                session.get(IndexingControl, "active").active_configuration_id
                == source.configuration_id
            )
            target_states = session.scalars(
                select(DocumentIndexState).where(
                    DocumentIndexState.configuration_id == target.configuration_id
                )
            ).all()
            assert len(target_states) == 2
            assert all(state.status == "indexed" for state in target_states)
        items = list_embedding_migration_items(engine, migration.id, phase="snapshot")
        assert [item.status for item in items] == ["succeeded", "succeeded"]
        assert [item.attempt_count for item in items] == [1, 1]
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_empty_snapshot_and_compatible_collection_reuse(engine, settings):
    _activate_source_configuration(engine)
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)
    await qdrant.ensure_bootstrap_collection(target)
    migration = create_embedding_migration(engine, "target-model")
    worker = MigrationSnapshotWorker(
        engine,
        settings,
        embedding_client=FakeEmbeddingClient(),
        qdrant_service=qdrant,
    )

    try:
        result = await worker.run_snapshot(migration.id, "empty-worker")
        assert result.snapshot_complete is True
        assert result.snapshot_high_water_sequence == 0
        assert result.snapshot_items_total == result.snapshot_items_done == 0
        assert await qdrant.collection_exists(target.collection_name)
        repeated = await worker.run_snapshot(migration.id, "empty-worker")
        assert repeated.target_configuration_id == target.configuration_id
        assert repeated.snapshot_generation == result.snapshot_generation
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_snapshot_compare_and_set_advances_stale_target_index_state(engine, settings):
    source = _activate_source_configuration(engine)
    _, old_hash = _insert_document(engine, "doc-a", "old content")
    target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)
    register_building_configuration(engine, target)
    new_hash = hashlib.sha256(b"new content").hexdigest()
    with Session(engine) as session, session.begin():
        document = session.get(Document, "doc-a")
        document.content = "new content"
        document.version = 2
        document.content_hash = new_hash
        document.char_count = len(document.content)
        chunk = session.scalar(select(Chunk).where(Chunk.document_id == "doc-a"))
        chunk.text = "new content"
        chunk.content_hash = new_hash
        chunk.end_offset = len(chunk.text)
        session.add(
            DocumentIndexState(
                document_id="doc-a",
                configuration_id=target.configuration_id,
                model_name=target.model_name,
                model_digest=target.model_digest,
                vector_dimension=target.vector_dimension,
                document_version=1,
                content_hash=old_hash,
                status=DocumentIndexStatus.OUTDATED.value,
                attempt_count=1,
            )
        )
        record_document_change_event(
            session,
            "doc-a",
            "upsert",
            document_version=2,
            content_hash=new_hash,
        )
    migration = create_embedding_migration(engine, "target-model")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=FakeEmbeddingClient(), qdrant_service=qdrant
    )

    try:
        result = await worker.run_snapshot(migration.id, "state-cas-worker")
        item = list_embedding_migration_items(engine, migration.id, phase="snapshot")[0]
        with Session(engine) as session:
            state = session.get(DocumentIndexState, ("doc-a", target.configuration_id))
            assert state is not None
            assert state.status == DocumentIndexStatus.INDEXED.value
            assert state.document_version == 2
            assert state.content_hash == new_hash
        assert item.status == "succeeded"
        assert result.snapshot_high_water_sequence == 1
        assert source.configuration_id != target.configuration_id
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_interrupted_snapshot_capture_uses_new_generation_without_duplicates(
    engine, settings, monkeypatch
):
    _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha")
    _insert_document(engine, "doc-b", "bravo")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    worker = MigrationSnapshotWorker(
        engine,
        settings,
        embedding_client=FakeEmbeddingClient(),
        qdrant_service=qdrant,
        snapshot_page_size=1,
    )
    migration = create_embedding_migration(engine, "target-model")
    original_create_items = migration_snapshot.create_embedding_migration_items
    page_count = 0

    def interrupt_after_first_page(*args, **kwargs):
        nonlocal page_count
        page_count += 1
        if page_count == 2:
            raise RuntimeError("simulated interruption during snapshot capture")
        return original_create_items(*args, **kwargs)

    monkeypatch.setattr(
        migration_snapshot, "create_embedding_migration_items", interrupt_after_first_page
    )
    try:
        with pytest.raises(RuntimeError, match="during snapshot capture"):
            await worker.run_snapshot(migration.id, "snapshot-recovery-worker")
        partial = get_embedding_migration(engine, migration.id)
        assert partial is not None
        assert partial.snapshot_generation == 1
        assert partial.snapshot_complete is False
        assert partial.snapshot_items_total == 1

        monkeypatch.setattr(
            migration_snapshot, "create_embedding_migration_items", original_create_items
        )
        result = await worker.run_snapshot(migration.id, "snapshot-recovery-worker")
        current_items = list_embedding_migration_items(
            engine, migration.id, phase="snapshot", limit=10
        )
        assert result.snapshot_generation == 2
        assert result.snapshot_complete is True
        assert result.snapshot_items_total == result.snapshot_items_done == 2
        assert len(current_items) == 3
        assert len([item for item in current_items if item.snapshot_generation == 2]) == 2
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_snapshot_watermark_is_stable_and_post_watermark_events_supersede_items(
    engine, settings, monkeypatch
):
    _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha")
    _insert_document(engine, "doc-b", "bravo")
    _insert_document(engine, "doc-c", "charlie")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    embedding = FakeEmbeddingClient()
    worker = MigrationSnapshotWorker(
        engine,
        settings,
        embedding_client=embedding,
        qdrant_service=qdrant,
        snapshot_page_size=1,
    )
    migration = create_embedding_migration(engine, "target-model")
    original_create_items = migration_snapshot.create_embedding_migration_items
    changed = False

    def create_page_then_mutate(*args, **kwargs):
        nonlocal changed
        result = original_create_items(*args, **kwargs)
        if not changed:
            changed = True
            updated_hash = hashlib.sha256(b"bravo updated").hexdigest()
            new_hash = hashlib.sha256(b"delta").hexdigest()
            with Session(engine) as session, session.begin():
                document = session.get(Document, "doc-b")
                document.content = "bravo updated"
                document.version = 2
                document.content_hash = updated_hash
                chunk = session.scalar(select(Chunk).where(Chunk.document_id == "doc-b"))
                chunk.text = "bravo updated"
                chunk.content_hash = updated_hash
                session.add(
                    Document(
                        id="doc-d",
                        original_url="https://example.test/doc-d",
                        normalized_url="https://example.test/doc-d",
                        final_url="https://example.test/doc-d",
                        title="doc-d",
                        content="delta",
                        content_truncated=False,
                        category="other",
                        retrieved_at=datetime.now(UTC),
                        content_hash=new_hash,
                        status="ready",
                        version=1,
                        chunk_count=1,
                        char_count=5,
                    )
                )
                session.add(
                    Chunk(
                        id="chunk-doc-d",
                        document_id="doc-d",
                        chunk_index=0,
                        text="delta",
                        char_count=5,
                        token_estimate=1,
                        heading_path="",
                        start_offset=0,
                        end_offset=5,
                        content_hash=new_hash,
                    )
                )
                record_document_change_event(
                    session,
                    "doc-b",
                    "upsert",
                    document_version=2,
                    content_hash=updated_hash,
                )
                record_document_change_event(
                    session,
                    "doc-d",
                    "upsert",
                    document_version=1,
                    content_hash=new_hash,
                )
        return result

    monkeypatch.setattr(
        migration_snapshot, "create_embedding_migration_items", create_page_then_mutate
    )
    try:
        result = await worker.run_snapshot(migration.id, "watermark-worker")
        items = list_embedding_migration_items(engine, migration.id, phase="snapshot", limit=10)
        item_by_document = {item.document_id_snapshot: item for item in items}

        assert result.snapshot_high_water_sequence == 0
        assert set(item_by_document) == {"doc-a", "doc-b", "doc-c"}
        assert item_by_document["doc-b"].document_version == 1
        assert item_by_document["doc-b"].status == "superseded"
        assert item_by_document["doc-a"].status == "succeeded"
        assert item_by_document["doc-c"].status == "succeeded"
        assert result.snapshot_items_total == result.snapshot_items_done == 3
        target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)
        assert _count_points(qdrant, target.collection_name) == 2
        with Session(engine) as session:
            assert session.scalar(select(Document).where(Document.id == "doc-d")) is not None
            assert session.scalar(select(func.max(DocumentChangeEvent.sequence))) == 2
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_target_equal_to_active_is_rejected_without_pointer_change(engine, settings):
    source = create_embedding_configuration("source-model", SOURCE_DIGEST, 3)
    register_building_configuration(engine, source)
    activate_initial_configuration(engine, source, "bootstrap-run")
    migration = create_embedding_migration(engine, "source-model")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    worker = MigrationSnapshotWorker(
        engine,
        settings,
        embedding_client=FakeEmbeddingClient(digest=SOURCE_DIGEST),
        qdrant_service=qdrant,
    )
    try:
        with pytest.raises(IndexingServiceError, match="identical to the active configuration"):
            await worker.run_snapshot(migration.id, "same-target-worker")
        current = get_embedding_migration(engine, migration.id)
        assert current is not None
        assert current.state == "failed"
        assert current.last_error_code == "migration_target_same_as_active"
        with Session(engine) as session:
            control = session.get(IndexingControl, "active")
            assert control.active_configuration_id == source.configuration_id
        assert not await qdrant.collection_exists(source.collection_name)
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_incompatible_target_collection_is_preserved_and_pointer_unchanged(engine, settings):
    source = _activate_source_configuration(engine)
    target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    await asyncio.to_thread(
        qdrant.client.create_collection,
        collection_name=target.collection_name,
        vectors_config=models.VectorParams(size=4, distance=models.Distance.COSINE),
    )
    migration = create_embedding_migration(engine, "target-model")
    worker = MigrationSnapshotWorker(
        engine,
        settings,
        embedding_client=FakeEmbeddingClient(),
        qdrant_service=qdrant,
    )
    try:
        with pytest.raises(QdrantIndexError, match="does not match"):
            await worker.run_snapshot(migration.id, "incompatible-worker")
        result = get_embedding_migration(engine, migration.id)
        assert result is not None
        assert result.state == "failed"
        assert result.target_configuration_id == target.configuration_id
        assert result.frozen_target_configuration_json == target.configuration_json
        info = await asyncio.to_thread(qdrant.client.get_collection, target.collection_name)
        assert info.config.params.vectors.size == 4
        assert (await asyncio.to_thread(qdrant.client.get_collections)).collections
        assert source.configuration_id != result.target_configuration_id
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_missing_model_and_digest_change_fail_without_active_pointer_mutation(
    engine, settings
):
    source = _activate_source_configuration(engine)
    missing_migration = create_embedding_migration(engine, "missing-model")

    class MissingModel(FakeEmbeddingClient):
        async def get_model_digest(self, *, force_refresh=False, model_name=None):
            del force_refresh, model_name
            raise EmbeddingError("embedding_model_missing", "Install the model manually.")

    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    missing_worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=MissingModel(), qdrant_service=qdrant
    )
    with pytest.raises(EmbeddingError, match="Install the model"):
        await missing_worker.run_snapshot(missing_migration.id, "missing-worker")
    missing_state = get_embedding_migration(engine, missing_migration.id)
    assert missing_state is not None and missing_state.last_error_code == "embedding_model_missing"

    digest_migration = create_embedding_migration(engine, "target-model")
    changing_embedding = FakeEmbeddingClient()
    changing_embedding.digest_overrides = [TARGET_DIGEST, "c" * 64]
    changed_worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=changing_embedding, qdrant_service=qdrant
    )
    with pytest.raises(IndexingServiceError, match="digest changed during dimension discovery"):
        await changed_worker.run_snapshot(digest_migration.id, "digest-worker")
    with Session(engine) as session:
        control = session.get(IndexingControl, "active")
        assert control.active_configuration_id == source.configuration_id
    await qdrant.close()


@pytest.mark.asyncio
async def test_verification_failure_retries_idempotently(engine, settings, monkeypatch):
    _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    embedding = FakeEmbeddingClient()
    worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=embedding, qdrant_service=qdrant
    )
    migration = create_embedding_migration(engine, "target-model")
    real_retrieve = qdrant.client.retrieve
    failed = False

    def fail_first_retrieve(*args, **kwargs):
        nonlocal failed
        if not failed:
            failed = True
            raise RuntimeError("injected read-after-write verification failure")
        return real_retrieve(*args, **kwargs)

    monkeypatch.setattr(qdrant.client, "retrieve", fail_first_retrieve)
    try:
        first = await worker.run_snapshot(migration.id, "retry-worker")
        assert first.snapshot_items_done == 0
        item = list_embedding_migration_items(engine, migration.id, phase="snapshot")[0]
        assert item.status == "failed"
        claim = get_vector_work_claim(engine, "doc-a")
        assert claim is not None and claim.operation_state == VectorWorkOperationState.IDLE.value

        monkeypatch.setattr(qdrant.client, "retrieve", real_retrieve)
        second = await worker.run_snapshot(migration.id, "retry-worker")
        item = list_embedding_migration_items(engine, migration.id, phase="snapshot")[0]
        assert second.snapshot_items_done == second.snapshot_items_total == 1
        assert item.status == "succeeded"
        assert item.attempt_count == 2
        assert len(embedding.embed_calls) == 2
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_same_dimension_wrong_vector_does_not_complete_snapshot_item(
    engine, settings, monkeypatch
):
    _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=FakeEmbeddingClient(), qdrant_service=qdrant
    )
    migration = create_embedding_migration(engine, "target-model")
    retrieve = qdrant.client.retrieve

    def return_wrong_vector(*args, **kwargs):
        points = retrieve(*args, **kwargs)
        point = points[0]
        return [
            type(point)(
                id=point.id,
                payload=point.payload,
                vector=[0.0, 1.0, 0.0],
            )
        ]

    monkeypatch.setattr(qdrant.client, "retrieve", return_wrong_vector)
    try:
        result = await worker.run_snapshot(migration.id, "wrong-vector-worker")
        item = list_embedding_migration_items(engine, migration.id, phase="snapshot")[0]
        assert result.snapshot_items_done == 0
        assert item.status == "failed"
        assert item.last_error_code == "vector_upsert_failed"
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_partial_qdrant_upsert_is_retried_idempotently(engine, settings, monkeypatch):
    _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=FakeEmbeddingClient(), qdrant_service=qdrant
    )
    migration = create_embedding_migration(engine, "target-model")
    original_upsert = qdrant.client.upsert
    attempts = 0

    def partially_fail_first_upsert(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        result = original_upsert(*args, **kwargs)
        if attempts == 1:
            raise RuntimeError("injected partial response after persisted upsert")
        return result

    monkeypatch.setattr(qdrant.client, "upsert", partially_fail_first_upsert)
    try:
        result = await worker.run_snapshot(migration.id, "partial-upsert-worker")
        item = list_embedding_migration_items(engine, migration.id, phase="snapshot")[0]
        target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)
        assert attempts == 2
        assert item.status == "succeeded"
        assert result.snapshot_items_done == result.snapshot_items_total == 1
        assert _count_points(qdrant, target.collection_name) == 1
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_crash_after_verified_upsert_retries_from_durable_item(engine, settings, monkeypatch):
    _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=FakeEmbeddingClient(), qdrant_service=qdrant
    )
    migration = create_embedding_migration(engine, "target-model")
    original_complete = migration_snapshot.complete_embedding_migration_snapshot_item

    def crash_before_checkpoint(*args, **kwargs):
        raise RuntimeError("simulated worker interruption before item checkpoint")

    monkeypatch.setattr(
        migration_snapshot,
        "complete_embedding_migration_snapshot_item",
        crash_before_checkpoint,
    )
    try:
        with pytest.raises(RuntimeError, match="before item checkpoint"):
            await worker.run_snapshot(migration.id, "crash-worker")
        item = list_embedding_migration_items(engine, migration.id, phase="snapshot")[0]
        assert item.status == "processing"
        claim = get_vector_work_claim(engine, "doc-a")
        assert claim is not None and claim.operation_state == VectorWorkOperationState.IDLE.value

        monkeypatch.setattr(
            migration_snapshot,
            "complete_embedding_migration_snapshot_item",
            original_complete,
        )
        result = await worker.run_snapshot(migration.id, "crash-worker")
        item = list_embedding_migration_items(engine, migration.id, phase="snapshot")[0]
        assert result.snapshot_items_done == result.snapshot_items_total == 1
        assert item.status == "succeeded"
        assert item.attempt_count == 2
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_document_deletion_during_embedding_supersedes_snapshot_and_keeps_outbox(
    engine, settings
):
    _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha")
    deleted = False

    def delete_during_embed():
        nonlocal deleted
        if not deleted:
            deleted = True
            delete_document(engine, "doc-a")

    embedding = FakeEmbeddingClient(on_document_embed=delete_during_embed)
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=embedding, qdrant_service=qdrant
    )
    migration = create_embedding_migration(engine, "target-model")

    try:
        result = await worker.run_snapshot(migration.id, "delete-race-worker")
        item = list_embedding_migration_items(engine, migration.id, phase="snapshot")[0]
        assert item.status == "superseded"
        assert result.snapshot_items_done == result.snapshot_items_total == 1
        target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)
        assert _count_points(qdrant, target.collection_name) == 0
        with Session(engine) as session:
            assert session.get(Document, "doc-a") is None
            assert session.scalar(select(DocumentChangeEvent.sequence)) is not None
            assert (
                session.scalar(
                    select(DocumentIndexState).where(
                        DocumentIndexState.document_id == "doc-a",
                        DocumentIndexState.configuration_id == target.configuration_id,
                    )
                )
                is None
            )
            assert (
                session.scalar(
                    select(VectorCleanupOutbox).where(
                        VectorCleanupOutbox.document_id_snapshot == "doc-a"
                    )
                )
                is not None
            )
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_cleanup_waits_for_inflight_migration_upsert_then_removes_target_point(
    engine, settings, monkeypatch
):
    source = _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    embedding = FakeEmbeddingClient()
    worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=embedding, qdrant_service=qdrant
    )
    manager = IndexingManager(engine, settings, embedding_client=embedding, qdrant_service=qdrant)
    migration = create_embedding_migration(engine, "target-model")
    upsert_started = threading.Event()
    allow_upsert = threading.Event()
    real_upsert = qdrant.client.upsert

    def pause_upsert(*args, **kwargs):
        upsert_started.set()
        if not allow_upsert.wait(timeout=10):
            raise TimeoutError("test did not release paused Qdrant upsert")
        return real_upsert(*args, **kwargs)

    monkeypatch.setattr(qdrant.client, "upsert", pause_upsert)
    task = asyncio.create_task(worker.run_snapshot(migration.id, "race-worker"))
    try:
        assert await asyncio.to_thread(upsert_started.wait, 5)
        claim = get_vector_work_claim(engine, "doc-a")
        assert claim is not None
        assert claim.operation_state == VectorWorkOperationState.IN_FLIGHT.value

        delete_document(engine, "doc-a")
        await manager.process_cleanup_once()
        with Session(engine) as session:
            outbox = session.scalar(
                select(VectorCleanupOutbox).where(
                    VectorCleanupOutbox.document_id_snapshot == "doc-a"
                )
            )
            assert outbox is not None and outbox.processed_at is None

        allow_upsert.set()
        result = await task
        item = list_embedding_migration_items(engine, migration.id, phase="snapshot")[0]
        target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)
        assert result.snapshot_items_done == result.snapshot_items_total == 1
        assert item.status == "superseded"
        assert _count_points(qdrant, target.collection_name) == 1
        assert active_configuration(engine).configuration_id == source.configuration_id

        with Session(engine) as session, session.begin():
            outbox = session.scalar(
                select(VectorCleanupOutbox).where(
                    VectorCleanupOutbox.document_id_snapshot == "doc-a"
                )
            )
            outbox.next_attempt_at = datetime.now(UTC)

        await manager.process_cleanup_once()
        with Session(engine) as session:
            outbox = session.scalar(
                select(VectorCleanupOutbox).where(
                    VectorCleanupOutbox.document_id_snapshot == "doc-a"
                )
            )
            assert outbox is not None and outbox.processed_at is not None
        assert _count_points(qdrant, target.collection_name) == 0
    finally:
        allow_upsert.set()
        if not task.done():
            await task
        await manager.shutdown()


def test_cleanup_claim_prevents_migration_claim_after_deletion(engine):
    _activate_source_configuration(engine)
    _, content_hash = _insert_document(engine, "doc-a", "alpha")
    delete_document(engine, "doc-a")
    cleanup_claim = acquire_vector_work_claim(
        engine,
        "doc-a",
        VectorWorkOwnerKind.OUTBOX,
        "outbox-owner",
        lease_seconds=60,
    )
    assert cleanup_claim is not None
    mark_vector_work_in_flight(
        engine,
        "doc-a",
        VectorWorkOwnerKind.OUTBOX,
        "outbox-owner",
        cleanup_claim.fencing_token,
        VectorWorkOperationKind.DELETE,
    )

    with pytest.raises(VectorWorkDocumentChanged):
        acquire_vector_work_claim(
            engine,
            "doc-a",
            VectorWorkOwnerKind.MIGRATION,
            "migration-owner",
            lease_seconds=60,
            operation_kind=VectorWorkOperationKind.UPSERT,
            expected_document_version=1,
            expected_content_hash=content_hash,
            through_sequence=0,
        )

    current = get_vector_work_claim(engine, "doc-a")
    assert current is not None
    assert current.owner_kind == VectorWorkOwnerKind.OUTBOX.value
    assert current.operation_state == VectorWorkOperationState.IN_FLIGHT.value


@pytest.mark.asyncio
async def test_cleanup_defers_active_and_uncertain_vector_claims(engine, settings):
    _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha")
    delete_document(engine, "doc-a")
    claim = acquire_vector_work_claim(
        engine,
        "doc-a",
        VectorWorkOwnerKind.MIGRATION,
        "migration-owner",
        lease_seconds=60,
    )
    assert claim is not None
    mark_vector_work_in_flight(
        engine,
        "doc-a",
        VectorWorkOwnerKind.MIGRATION,
        "migration-owner",
        claim.fencing_token,
        VectorWorkOperationKind.UPSERT,
    )
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    manager = IndexingManager(
        engine, settings, embedding_client=FakeEmbeddingClient(), qdrant_service=qdrant
    )
    try:
        await manager.process_cleanup_once()
        with Session(engine) as session:
            outbox = session.scalar(select(VectorCleanupOutbox))
            assert outbox is not None and outbox.processed_at is None

        with Session(engine) as session, session.begin():
            session.execute(
                update(DocumentVectorWorkClaim)
                .where(DocumentVectorWorkClaim.document_id_snapshot == "doc-a")
                .values(lease_expires_at=datetime(2000, 1, 1, tzinfo=UTC))
            )
            outbox = session.scalar(select(VectorCleanupOutbox))
            outbox.next_attempt_at = datetime.now(UTC)
        await manager.process_cleanup_once()
        assert (
            get_vector_work_claim(engine, "doc-a").operation_state
            == VectorWorkOperationState.UNCERTAIN.value
        )
        with Session(engine) as session:
            outbox = session.scalar(select(VectorCleanupOutbox))
            assert outbox is not None and outbox.processed_at is None
    finally:
        await manager.shutdown()


@pytest.mark.asyncio
async def test_concurrent_cleanup_workers_are_serialized_by_vector_claim(
    engine, settings, monkeypatch
):
    _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha")
    delete_document(engine, "doc-a")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    first_manager = IndexingManager(
        engine, settings, embedding_client=FakeEmbeddingClient(), qdrant_service=qdrant
    )
    second_manager = IndexingManager(
        engine, settings, embedding_client=FakeEmbeddingClient(), qdrant_service=qdrant
    )
    delete_started = threading.Event()
    allow_delete = threading.Event()
    delete_calls = 0

    async def pause_delete(collection_name, document_id):
        nonlocal delete_calls
        delete_calls += 1
        delete_started.set()
        if not await asyncio.to_thread(allow_delete.wait, 10):
            raise TimeoutError("test did not release paused cleanup")

    monkeypatch.setattr(qdrant, "delete_document_points", pause_delete)
    first_task = asyncio.create_task(first_manager.process_cleanup_once())
    try:
        assert await asyncio.to_thread(delete_started.wait, 5)
        await second_manager.process_cleanup_once()
        with Session(engine) as session:
            outbox = session.scalar(select(VectorCleanupOutbox))
            assert outbox is not None and outbox.processed_at is None
        allow_delete.set()
        await first_task
        assert delete_calls == 1
        with Session(engine) as session:
            outbox = session.scalar(select(VectorCleanupOutbox))
            assert outbox is not None and outbox.processed_at is not None
    finally:
        allow_delete.set()
        if not first_task.done():
            await first_task
        await qdrant.close()


@pytest.mark.asyncio
async def test_cleanup_retries_after_qdrant_success_before_outbox_checkpoint(
    engine, settings, monkeypatch
):
    _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha")
    delete_document(engine, "doc-a")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    manager = IndexingManager(
        engine, settings, embedding_client=FakeEmbeddingClient(), qdrant_service=qdrant
    )
    complete_cleanup = indexing_service.complete_cleanup
    interrupted = False

    def interrupt_checkpoint(*args, **kwargs):
        nonlocal interrupted
        if not interrupted:
            interrupted = True
            raise RuntimeError("injected interruption before outbox checkpoint")
        return complete_cleanup(*args, **kwargs)

    monkeypatch.setattr(indexing_service, "complete_cleanup", interrupt_checkpoint)
    try:
        with pytest.raises(RuntimeError, match="injected interruption"):
            await manager.process_cleanup_once()
        with Session(engine) as session:
            outbox = session.scalar(select(VectorCleanupOutbox))
            claim = session.get(DocumentVectorWorkClaim, "doc-a")
            assert outbox is not None and outbox.processed_at is None
            assert claim is not None and claim.owner_id is None

        await manager.process_cleanup_once()
        with Session(engine) as session:
            outbox = session.scalar(select(VectorCleanupOutbox))
            assert outbox is not None and outbox.processed_at is not None
    finally:
        await manager.shutdown()


@pytest.mark.asyncio
async def test_document_update_during_embedding_supersedes_original_snapshot_item(engine, settings):
    _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha")
    updated_hash = hashlib.sha256(b"updated alpha").hexdigest()
    updated = False

    def update_during_embed():
        nonlocal updated
        if updated:
            return
        updated = True
        with Session(engine) as session, session.begin():
            document = session.get(Document, "doc-a")
            document.content = "updated alpha"
            document.version = 2
            document.content_hash = updated_hash
            document.char_count = len(document.content)
            chunk = session.scalar(select(Chunk).where(Chunk.document_id == "doc-a"))
            chunk.text = "updated alpha"
            chunk.content_hash = updated_hash
            chunk.end_offset = len(chunk.text)
            record_document_change_event(
                session,
                "doc-a",
                "upsert",
                document_version=2,
                content_hash=updated_hash,
            )

    embedding = FakeEmbeddingClient(on_document_embed=update_during_embed)
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=embedding, qdrant_service=qdrant
    )
    migration = create_embedding_migration(engine, "target-model")

    try:
        result = await worker.run_snapshot(migration.id, "update-race-worker")
        item = list_embedding_migration_items(engine, migration.id, phase="snapshot")[0]
        assert item.status == "superseded"
        assert item.document_version == 1
        assert item.content_hash == hashlib.sha256(b"alpha").hexdigest()
        assert result.snapshot_items_done == result.snapshot_items_total == 1
        target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)
        assert _count_points(qdrant, target.collection_name) == 0
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_concurrent_worker_is_rejected_by_persisted_migration_lease(engine, settings):
    _activate_source_configuration(engine)
    _insert_document(engine, "doc-a", "alpha")
    started = asyncio.Event()
    release = asyncio.Event()

    class PausingEmbedding(FakeEmbeddingClient):
        async def embed(self, inputs, **kwargs):
            if inputs != [DIMENSION_PROBE] and not started.is_set():
                started.set()
                await release.wait()
            return await super().embed(inputs, **kwargs)

    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    first_worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=PausingEmbedding(), qdrant_service=qdrant
    )
    second_worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=FakeEmbeddingClient(), qdrant_service=qdrant
    )
    migration = create_embedding_migration(engine, "target-model")
    task = asyncio.create_task(first_worker.run_snapshot(migration.id, "lease-owner-a"))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        with pytest.raises(MigrationLeaseLost):
            await second_worker.run_snapshot(migration.id, "lease-owner-b")
        release.set()
        result = await task
        assert result.snapshot_items_done == result.snapshot_items_total == 1
    finally:
        release.set()
        await qdrant.close()


@pytest.mark.asyncio
async def test_catch_up_reconciles_sparse_events_to_current_version_without_touching_source(
    engine, settings
):
    source = _activate_source_configuration(engine)
    _insert_document(engine, "doc-catch-up", "initial")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    await qdrant.ensure_bootstrap_collection(source)
    header = read_document_header(engine, "doc-catch-up")
    chunks = load_chunk_page(engine, "doc-catch-up", offset=0, limit=1)
    assert header is not None
    await qdrant.upsert_and_verify(
        source, header, chunks, [[1.0, 2.0, 3.0]], datetime.now(UTC).isoformat()
    )
    initial_source_count = _count_points(qdrant, source.collection_name)
    migration = create_embedding_migration(engine, "target-model")
    embedding = FakeEmbeddingClient()
    worker = MigrationSnapshotWorker(
        engine,
        settings,
        embedding_client=embedding,
        qdrant_service=qdrant,
        snapshot_page_size=1,
    )
    target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)

    try:
        snapshot = await worker.run_snapshot(migration.id, "snapshot-worker")
        _update_document(engine, "doc-catch-up", "first update", 2, sequence=5)
        final_hash = _update_document(engine, "doc-catch-up", "final update", 3, sequence=17)
        _insert_document(engine, "doc-created-after-snapshot", "new document")
        with Session(engine) as session, session.begin():
            document = session.get(Document, "doc-created-after-snapshot")
            session.add(
                DocumentChangeEvent(
                    sequence=25,
                    document_id_snapshot=document.id,
                    event_kind=DocumentChangeEventKind.UPSERT.value,
                    document_version=document.version,
                    content_hash=document.content_hash,
                )
            )

        result = await worker.run_catch_up(migration.id, "catch-up-worker")
        items = sorted(
            list_embedding_migration_items(engine, migration.id, phase="catch_up"),
            key=lambda item: item.event_sequence,
        )
        points, _ = qdrant.client.scroll(
            collection_name=target.collection_name,
            limit=10,
            with_payload=True,
            with_vectors=True,
        )

        assert snapshot.snapshot_high_water_sequence == 0
        assert result.state == "catching_up"
        assert result.applied_sequence == result.catch_up_high_water_sequence == 25
        assert [item.event_sequence for item in items] == [5, 17, 25]
        assert [item.status for item in items] == ["succeeded", "succeeded", "succeeded"]
        assert len(points) == 2
        updated_point = next(
            point for point in points if point.payload["document_id"] == "doc-catch-up"
        )
        assert updated_point.payload["document_version"] == 3
        assert updated_point.payload["content_hash"] == final_hash
        assert _count_points(qdrant, source.collection_name) == initial_source_count
        assert active_configuration(engine).configuration_id == source.configuration_id
        assert sum(inputs != [DIMENSION_PROBE] for _, inputs in embedding.embed_calls) == 3
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_catch_up_with_no_new_events_exposes_verified_snapshot_boundary(engine, settings):
    _activate_source_configuration(engine)
    migration = create_embedding_migration(engine, "target-model")
    worker, qdrant = _worker(engine, settings)
    try:
        snapshot = await worker.run_snapshot(migration.id, "snapshot-worker")
        result = await worker.run_catch_up(migration.id, "catch-up-worker")

        assert snapshot.snapshot_high_water_sequence == 0
        assert result.state == "catching_up"
        assert result.applied_sequence == result.catch_up_high_water_sequence == 0
        assert list_embedding_migration_items(engine, migration.id, phase="catch_up") == []
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_catch_up_and_phase2a_indexing_write_distinct_configurations_concurrently(
    engine, settings
):
    source = _activate_source_configuration(engine)
    _insert_document(engine, "doc-parallel-indexing", "initial")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    await qdrant.ensure_bootstrap_collection(source)
    header = read_document_header(engine, "doc-parallel-indexing")
    chunks = load_chunk_page(engine, "doc-parallel-indexing", offset=0, limit=1)
    assert header is not None
    await qdrant.upsert_and_verify(
        source, header, chunks, [[1.0, 2.0, 3.0]], datetime.now(UTC).isoformat()
    )
    migration = create_embedding_migration(engine, "target-model")
    target_worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=FakeEmbeddingClient(), qdrant_service=qdrant
    )
    await target_worker.run_snapshot(migration.id, "snapshot-worker")
    _update_document(engine, "doc-parallel-indexing", "updated content", 2)

    both_embedding = asyncio.Event()
    release_embedding = asyncio.Event()
    embeddings_started = 0

    class PausingEmbedding(FakeEmbeddingClient):
        async def embed(self, inputs, **kwargs):
            nonlocal embeddings_started
            if inputs != [DIMENSION_PROBE]:
                embeddings_started += 1
                if embeddings_started == 2:
                    both_embedding.set()
                await release_embedding.wait()
            return await super().embed(inputs, **kwargs)

    active_manager = IndexingManager(
        engine,
        settings,
        embedding_client=PausingEmbedding(digest=SOURCE_DIGEST, model_name="source-model"),
        qdrant_service=qdrant,
    )
    target_worker.embedding = PausingEmbedding()
    try:
        run_id, count = await active_manager.create_document_run("doc-parallel-indexing")
        assert count == 1
        active_task = active_manager._tasks[run_id]
        catch_up_task = asyncio.create_task(
            target_worker.run_catch_up(migration.id, "catch-up-worker")
        )
        await asyncio.wait_for(both_embedding.wait(), timeout=5)
        release_embedding.set()
        await asyncio.gather(active_task, catch_up_task)

        target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)
        active_points, _ = qdrant.client.scroll(
            collection_name=source.collection_name, limit=10, with_payload=True
        )
        target_points, _ = qdrant.client.scroll(
            collection_name=target.collection_name, limit=10, with_payload=True
        )
        assert len(active_points) == len(target_points) == 1
        assert active_points[0].payload["document_version"] == 2
        assert target_points[0].payload["document_version"] == 2
        assert active_configuration(engine).configuration_id == source.configuration_id
        assert get_embedding_migration(engine, migration.id).applied_sequence == 1
    finally:
        release_embedding.set()
        await active_manager.shutdown()
        await qdrant.close()


@pytest.mark.asyncio
async def test_catch_up_replays_new_events_and_delete_waits_for_inflight_upsert(
    engine, settings, monkeypatch
):
    source = _activate_source_configuration(engine)
    _insert_document(engine, "doc-catch-up-delete", "initial")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    embedding = FakeEmbeddingClient()
    worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=embedding, qdrant_service=qdrant
    )
    second_worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=FakeEmbeddingClient(), qdrant_service=qdrant
    )
    manager = IndexingManager(engine, settings, embedding_client=embedding, qdrant_service=qdrant)
    migration = create_embedding_migration(engine, "target-model")
    target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)
    upsert_started = threading.Event()
    allow_upsert = threading.Event()
    real_upsert = qdrant.client.upsert

    await worker.run_snapshot(migration.id, "snapshot-worker")
    _update_document(engine, "doc-catch-up-delete", "updated", 2)

    def pause_upsert(*args, **kwargs):
        upsert_started.set()
        if not allow_upsert.wait(timeout=10):
            raise TimeoutError("test did not release paused catch-up upsert")
        return real_upsert(*args, **kwargs)

    monkeypatch.setattr(qdrant.client, "upsert", pause_upsert)
    task = asyncio.create_task(worker.run_catch_up(migration.id, "catch-up-worker"))
    try:
        assert await asyncio.to_thread(upsert_started.wait, 5)
        claim = get_vector_work_claim(engine, "doc-catch-up-delete")
        assert claim is not None
        assert claim.operation_state == VectorWorkOperationState.IN_FLIGHT.value
        with pytest.raises(MigrationLeaseLost):
            await second_worker.run_catch_up(migration.id, "second-catch-up-worker")
        with pytest.raises(MigrationLeaseLost):
            await second_worker.run_snapshot(migration.id, "snapshot-racing-worker")

        delete_document(engine, "doc-catch-up-delete")
        await manager.process_cleanup_once()
        with Session(engine) as session:
            outbox = session.scalar(select(VectorCleanupOutbox))
            assert outbox is not None and outbox.processed_at is None

        allow_upsert.set()
        result = await task
        items = sorted(
            list_embedding_migration_items(engine, migration.id, phase="catch_up"),
            key=lambda item: item.event_sequence,
        )
        assert result.applied_sequence == result.catch_up_high_water_sequence
        assert [item.status for item in items] == ["superseded", "succeeded"]
        assert _count_points(qdrant, target.collection_name) == 0
        claim = get_vector_work_claim(engine, "doc-catch-up-delete")
        assert claim is not None
        assert claim.operation_state == VectorWorkOperationState.IDLE.value
        assert claim.owner_id is None
        assert claim.fencing_token >= 2
        with Session(engine) as session, session.begin():
            outbox = session.scalar(select(VectorCleanupOutbox))
            assert outbox is not None and outbox.processed_at is None
            outbox.next_attempt_at = datetime.now(UTC)

        await manager.process_cleanup_once()
        with Session(engine) as session:
            outbox = session.scalar(select(VectorCleanupOutbox))
            assert outbox is not None and outbox.processed_at is not None
        assert _count_points(qdrant, target.collection_name) == 0
        assert active_configuration(engine).configuration_id == source.configuration_id
    finally:
        allow_upsert.set()
        if not task.done():
            await task
        await manager.shutdown()
        await qdrant.close()


@pytest.mark.asyncio
async def test_catch_up_metadata_refresh_detaches_source_without_reembedding(engine, settings):
    source = _activate_source_configuration(engine)
    now = datetime.now(UTC)
    with Session(engine) as session, session.begin():
        session.add(
            Source(
                id="source-detach",
                name="Example source",
                url="https://example.test/",
                normalized_url="https://example.test/",
                category="other",
                source_type="web_page",
                enabled=True,
                created_at=now,
                updated_at=now,
            )
        )
    _insert_document(engine, "doc-detach", "same content", source_id="source-detach")
    embedding = FakeEmbeddingClient()
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=embedding, qdrant_service=qdrant
    )
    migration = create_embedding_migration(engine, "target-model")
    target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)

    try:
        await worker.run_snapshot(migration.id, "snapshot-worker")
        with Session(engine) as session, session.begin():
            document = session.get(Document, "doc-detach")
            document.source_id = None
            document.title = "Detached source metadata"
            record_document_change_event(
                session,
                document.id,
                DocumentChangeEventKind.METADATA_REFRESH,
                document_version=document.version,
                content_hash=document.content_hash,
            )
        result = await worker.run_catch_up(migration.id, "catch-up-worker")
        items = list_embedding_migration_items(engine, migration.id, phase="catch_up")
        points, _ = qdrant.client.scroll(
            collection_name=target.collection_name,
            limit=10,
            with_payload=True,
            with_vectors=True,
        )

        assert result.applied_sequence == result.catch_up_high_water_sequence == 1
        assert len(items) == 1 and items[0].status == "succeeded"
        assert len(points) == 1
        assert points[0].payload["document_title"] == "Detached source metadata"
        assert "source_id" not in points[0].payload
        assert sum(inputs != [DIMENSION_PROBE] for _, inputs in embedding.embed_calls) == 1
        assert active_configuration(engine).configuration_id == source.configuration_id
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_catch_up_removes_target_points_for_ready_document_with_no_chunks(engine, settings):
    _activate_source_configuration(engine)
    _insert_document(engine, "doc-empty-chunks", "content")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=FakeEmbeddingClient(), qdrant_service=qdrant
    )
    migration = create_embedding_migration(engine, "target-model")
    target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)

    try:
        await worker.run_snapshot(migration.id, "snapshot-worker")
        with Session(engine) as session, session.begin():
            document = session.get(Document, "doc-empty-chunks")
            chunk = session.scalar(select(Chunk).where(Chunk.document_id == document.id))
            session.delete(chunk)
            document.chunk_count = 0
            record_document_change_event(
                session,
                document.id,
                DocumentChangeEventKind.METADATA_REFRESH,
                document_version=document.version,
                content_hash=document.content_hash,
            )
        result = await worker.run_catch_up(migration.id, "catch-up-worker")
        items = list_embedding_migration_items(engine, migration.id, phase="catch_up")

        assert result.applied_sequence == result.catch_up_high_water_sequence == 1
        assert len(items) == 1 and items[0].status == "succeeded"
        assert _count_points(qdrant, target.collection_name) == 0
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_catch_up_restart_after_qdrant_mutation_does_not_checkpoint_early(
    engine, settings, monkeypatch
):
    _activate_source_configuration(engine)
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    embedding = FakeEmbeddingClient()
    worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=embedding, qdrant_service=qdrant
    )
    migration = create_embedding_migration(engine, "target-model")
    target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)

    try:
        await worker.run_snapshot(migration.id, "snapshot-worker")
        _insert_document(engine, "doc-restart", "created after snapshot")
        with Session(engine) as session, session.begin():
            document = session.get(Document, "doc-restart")
            record_document_change_event(
                session,
                document.id,
                DocumentChangeEventKind.UPSERT,
                document_version=document.version,
                content_hash=document.content_hash,
            )
        original_complete = migration_snapshot.complete_embedding_migration_catch_up_item

        def interrupt_before_checkpoint(*args, **kwargs):
            raise RuntimeError("interrupted before durable event completion")

        monkeypatch.setattr(
            migration_snapshot,
            "complete_embedding_migration_catch_up_item",
            interrupt_before_checkpoint,
        )
        with pytest.raises(RuntimeError, match="interrupted before durable event completion"):
            await worker.run_catch_up(migration.id, "first-catch-up-worker")

        interrupted = get_embedding_migration(engine, migration.id)
        interrupted_item = list_embedding_migration_items(engine, migration.id, phase="catch_up")[0]
        assert interrupted is not None
        assert interrupted.applied_sequence == 0
        assert interrupted_item.status == "processing"
        assert _count_points(qdrant, target.collection_name) == 1

        monkeypatch.setattr(
            migration_snapshot,
            "complete_embedding_migration_catch_up_item",
            original_complete,
        )
        result = await worker.run_catch_up(migration.id, "restart-catch-up-worker")
        item = list_embedding_migration_items(engine, migration.id, phase="catch_up")[0]
        assert result.applied_sequence == result.catch_up_high_water_sequence == 1
        assert item.status == "succeeded"
        assert item.attempt_count == 2
        assert _count_points(qdrant, target.collection_name) == 1
        assert sum(inputs != [DIMENSION_PROBE] for _, inputs in embedding.embed_calls) == 1
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_ambiguous_catch_up_upsert_keeps_event_uncheckpointed_and_claim_uncertain(
    engine, settings, monkeypatch
):
    _activate_source_configuration(engine)
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    worker = MigrationSnapshotWorker(
        engine, settings, embedding_client=FakeEmbeddingClient(), qdrant_service=qdrant
    )
    migration = create_embedding_migration(engine, "target-model")
    target = create_embedding_configuration("target-model", TARGET_DIGEST, 3)
    await worker.run_snapshot(migration.id, "snapshot-worker")
    _insert_document(engine, "doc-ambiguous", "created after snapshot")
    with Session(engine) as session, session.begin():
        document = session.get(Document, "doc-ambiguous")
        record_document_change_event(
            session,
            document.id,
            DocumentChangeEventKind.UPSERT,
            document_version=document.version,
            content_hash=document.content_hash,
        )
    real_upsert = qdrant.client.upsert

    def mutate_then_lose_response(*args, **kwargs):
        real_upsert(*args, **kwargs)
        raise ConnectionError("response lost after Qdrant mutation")

    monkeypatch.setattr(qdrant.client, "upsert", mutate_then_lose_response)
    try:
        result = await worker.run_catch_up(migration.id, "ambiguous-worker")
        item = list_embedding_migration_items(engine, migration.id, phase="catch_up")[0]
        claim = get_vector_work_claim(engine, "doc-ambiguous")

        assert result.applied_sequence == 0
        assert result.catch_up_high_water_sequence == 1
        assert item.status == "failed"
        assert item.last_error_code == "vector_upsert_failed"
        assert claim is not None
        assert claim.operation_state == VectorWorkOperationState.UNCERTAIN.value
        assert claim.owner_id == migration.id
        assert _count_points(qdrant, target.collection_name) == 1
    finally:
        await qdrant.close()
