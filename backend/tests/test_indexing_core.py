import asyncio
import hashlib
import os
import uuid
from datetime import UTC, datetime

import httpx
import pytest
from qdrant_client import QdrantClient
from qdrant_client import models as qdrant_models
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.db.database import create_database_engine, initialize_database
from app.db.models import (
    Chunk,
    Document,
    DocumentIndexState,
    DocumentVectorWorkClaim,
    IndexingRun,
    IndexingRunItem,
    VectorCleanupOutbox,
    VectorWorkOperationState,
    utc_now,
)
from app.db.models import (
    EmbeddingConfiguration as EmbeddingConfigurationRow,
)
from app.services.embedding import (
    EmbeddingConfiguration,
    EmbeddingError,
    ModelDigest,
    OllamaEmbeddingClient,
    create_embedding_configuration,
)
from app.services.indexing import IndexingManager
from app.services.indexing_persistence import (
    ActiveIndexingRunExists,
    ChunkSnapshot,
    IndexingDocumentHeader,
    MaxAttemptsExceeded,
    activate_initial_configuration,
    active_configuration,
    mark_item_indexed,
    mark_states_for_document_mutation,
    recover_interrupted_indexing,
    register_building_configuration,
    registered_configurations,
    schedule_vector_cleanup,
    start_index_item,
)
from app.services.indexing_persistence import (
    create_document_run as persist_document_run,
)
from app.services.indexing_persistence import (
    create_retry_run as persist_retry_run,
)
from app.services.qdrant_index import (
    QdrantIndexError,
    QdrantIndexService,
    point_id_for_chunk,
)


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def _document(document_id: str, chunk_id: str, text: str) -> tuple[Document, Chunk]:
    content_hash = _digest(text)
    document = Document(
        id=document_id,
        source_id=None,
        original_url=f"https://example.com/{document_id}",
        normalized_url=f"https://example.com/{document_id}",
        final_url=f"https://example.com/{document_id}",
        title=document_id,
        content=text,
        content_truncated=False,
        category="other",
        content_hash=_digest(f"document:{text}"),
        status="ready",
        version=1,
        chunk_count=1,
        char_count=len(text),
    )
    chunk = Chunk(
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
    return document, chunk


def test_embedding_configuration_identity_and_point_ids():
    digest_a = _digest("model-a")
    digest_b = _digest("model-b")
    base = create_embedding_configuration("nomic-embed-text", digest_a, 768)

    assert (
        base.configuration_id
        != create_embedding_configuration("nomic-embed-text", digest_b, 768).configuration_id
    )
    assert (
        base.configuration_id
        != create_embedding_configuration("nomic-embed-text", digest_a, 512).configuration_id
    )
    assert (
        base.configuration_id
        != create_embedding_configuration(
            "nomic-embed-text", digest_a, 768, prefix_strategy="none_v1"
        ).configuration_id
    )
    assert base.collection_name.endswith(base.configuration_id[:8])
    arbitrary_id = point_id_for_chunk("not-a-uuid")
    assert point_id_for_chunk("not-a-uuid") == arbitrary_id
    assert arbitrary_id == str(uuid.uuid5(uuid.NAMESPACE_URL, "astra-knowledge-chunk:not-a-uuid"))
    valid_id = str(uuid.uuid4())
    assert point_id_for_chunk(valid_id) == valid_id


@pytest.mark.asyncio
async def test_ollama_embedding_prefix_and_validation(settings):
    seen_requests = []

    def handler(request):
        if request.url.path == "/api/tags":
            return httpx.Response(
                200,
                json={
                    "models": [
                        {
                            "name": "nomic-embed-text:latest",
                            "digest": _digest("nomic"),
                        }
                    ]
                },
            )
        seen_requests.append(request)
        return httpx.Response(200, json={"embeddings": [[0.1, 0.2], [0.3, 0.4]]})

    transport = httpx.MockTransport(handler)

    def client_factory(**kwargs):
        return httpx.AsyncClient(**kwargs, transport=transport)

    client = OllamaEmbeddingClient(settings, client_factory=client_factory)
    digest = await client.get_model_digest(force_refresh=True)
    vectors = await client.embed(
        ["first", "second"],
        document_prefix="search_document: ",
        expected_dimension=2,
    )
    payload = seen_requests[0].read()
    assert digest.model_name == settings.ollama_embedding_model
    assert len(vectors) == 2
    assert b"search_document: first" in payload
    assert b'"truncate":false' in payload

    bad_client = OllamaEmbeddingClient(
        settings,
        client_factory=lambda **kwargs: httpx.AsyncClient(
            **kwargs,
            transport=httpx.MockTransport(
                lambda request: httpx.Response(200, content=b'{"embeddings":[[NaN]]}')
            ),
        ),
    )
    with pytest.raises(EmbeddingError, match="non-finite"):
        await bad_client.embed(["bad"], document_prefix="")


@pytest.mark.asyncio
async def test_ollama_embedding_reports_missing_model_count_dimension_and_oversize(settings):
    def client_for(response):
        return OllamaEmbeddingClient(
            settings,
            client_factory=lambda **kwargs: httpx.AsyncClient(
                **kwargs,
                transport=httpx.MockTransport(lambda request: response),
            ),
        )

    with pytest.raises(EmbeddingError) as missing:
        await client_for(
            httpx.Response(
                200,
                json={"models": [{"name": "another-model", "digest": _digest("x")}]},
            )
        ).get_model_digest(force_refresh=True)
    assert missing.value.code == "embedding_model_missing"
    assert "ollama pull nomic-embed-text" in missing.value.message

    with pytest.raises(EmbeddingError) as wrong_count:
        await client_for(httpx.Response(200, json={"embeddings": [[0.1]]})).embed(
            ["one", "two"], document_prefix=""
        )
    assert wrong_count.value.code == "invalid_embedding_response"

    with pytest.raises(EmbeddingError) as wrong_dimension:
        await client_for(httpx.Response(200, json={"embeddings": [[0.1, 0.2]]})).embed(
            ["one"], document_prefix="", expected_dimension=3
        )
    assert wrong_dimension.value.code == "dimension_mismatch"

    with pytest.raises(EmbeddingError) as oversized:
        await client_for(
            httpx.Response(400, json={"error": "input exceeds maximum context length"})
        ).embed(["too long"], document_prefix="")
    assert oversized.value.code == "embedding_input_too_large"


@pytest.mark.asyncio
async def test_real_qdrant_bootstrap_reuse_upsert_and_delete(settings):
    config = create_embedding_configuration("nomic-embed-text", _digest("model"), 2)
    service = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    document, chunk = _document("doc-qdrant", str(uuid.uuid4()), "same content")
    current_chunk = Chunk(
        id=str(uuid.uuid4()),
        document_id=document.id,
        chunk_index=0,
        text=chunk.text,
        char_count=chunk.char_count,
        token_estimate=chunk.token_estimate,
        heading_path="",
        start_offset=0,
        end_offset=chunk.end_offset,
        content_hash=chunk.content_hash,
    )
    header = type(
        "Header",
        (),
        {
            "id": document.id,
            "source_id": None,
            "title": document.title,
            "normalized_url": document.normalized_url,
            "content_hash": document.content_hash,
            "version": document.version,
        },
    )()
    try:
        await service.ensure_bootstrap_collection(config)
        await service.upsert_and_verify(config, header, [chunk], [[0.1, 0.2]], "now")
        current_header = type(
            "Header",
            (),
            {
                "id": document.id,
                "source_id": None,
                "title": document.title,
                "normalized_url": document.normalized_url,
                "content_hash": document.content_hash,
                "version": 2,
            },
        )()
        await service.upsert_and_verify(
            config, current_header, [current_chunk], [[0.1, 0.2]], "now"
        )
        reused = await service.reusable_vectors(config, [chunk.content_hash])
        assert reused[chunk.content_hash] == pytest.approx([0.4472136, 0.8944272], rel=1e-6)

        await service.delete_older_document_versions(config, document.id, 2)
        assert (
            len(
                await service.retrieve_points(
                    config.collection_name, [point_id_for_chunk(chunk.id)]
                )
            )
            == 0
        )
        assert (
            len(
                await service.retrieve_points(
                    config.collection_name, [point_id_for_chunk(current_chunk.id)]
                )
            )
            == 1
        )
        await service.delete_document_points(config.collection_name, document.id)
        assert not await service.retrieve_points(
            config.collection_name,
            [point_id_for_chunk(chunk.id), point_id_for_chunk(current_chunk.id)],
        )
    finally:
        await service.close()


class FakeEmbeddingClient:
    def __init__(self, model_digest: str) -> None:
        self.digest = model_digest
        self.embedded_inputs: list[list[str]] = []

    async def get_model_digest(self, *, force_refresh: bool = False) -> ModelDigest:
        del force_refresh
        return ModelDigest("nomic-embed-text", self.digest)

    async def embed(
        self,
        inputs,
        *,
        document_prefix: str,
        expected_dimension: int | None = None,
    ):
        self.embedded_inputs.append([f"{document_prefix}{value}" for value in inputs])
        dimension = expected_dimension or 3
        return [[float(index + 1) for index in range(dimension)] for _ in inputs]


@pytest.mark.asyncio
async def test_indexing_bootstrap_and_reuses_vector_for_new_chunk_id(settings, tmp_path):
    engine = create_database_engine(f"sqlite:///{tmp_path / 'indexing.db'}")
    initialize_database(engine)
    text = "identical reusable chunk"
    first_document, first_chunk = _document("doc-first", str(uuid.uuid4()), text)
    first_document_id = first_document.id
    with Session(engine) as session, session.begin():
        session.add(first_document)
        session.flush()
        session.add(first_chunk)

    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    embedding = FakeEmbeddingClient(_digest("model"))
    manager = IndexingManager(
        engine,
        settings,
        embedding_client=embedding,
        qdrant_service=qdrant,
    )
    try:
        first_run, _ = await manager.create_document_run(first_document_id)
        await _wait_for_run(manager, first_run)
        assert len(embedding.embedded_inputs) == 2
        assert embedding.embedded_inputs[1] == ["search_document: identical reusable chunk"]

        second_document, second_chunk = _document("doc-second", str(uuid.uuid4()), text)
        second_document_id = second_document.id
        with Session(engine) as session, session.begin():
            session.add(second_document)
            session.flush()
            session.add(second_chunk)
            mark_states_for_document_mutation(session, second_document)
        second_run, _ = await manager.create_document_run(second_document_id)
        await _wait_for_run(manager, second_run)

        assert len(embedding.embedded_inputs) == 2
        result = await manager.get_run(second_run)
        assert result["status"] == "succeeded"
        assert result["reused_chunks"] == 1
        assert result["generated_chunks"] == 0
        with Session(engine) as session:
            state = session.get(
                DocumentIndexState,
                (second_document_id, result["configuration_id"]),
            )
            assert state.status == "indexed"
    finally:
        await manager.shutdown()
        engine.dispose()


def test_restart_recovery_marks_processing_indexing_interrupted(tmp_path):
    engine = create_database_engine(f"sqlite:///{tmp_path / 'interrupted.db'}")
    initialize_database(engine)
    document, chunk = _document("doc-interrupted", str(uuid.uuid4()), "interrupt me")
    document_id = document.id
    with Session(engine) as session, session.begin():
        session.add(document)
        session.flush()
        session.add(chunk)

    config = create_embedding_configuration("nomic-embed-text", _digest("interrupted"), 2)
    try:
        run_id, _, _ = persist_document_run(engine, document_id, max_attempts=3)
        activate_initial_configuration(engine, config, run_id)
        with Session(engine) as session:
            item_id = session.query(IndexingRunItem.id).filter_by(run_id=run_id).scalar()
        start_index_item(engine, item_id, config)
        assert recover_interrupted_indexing(engine) == 1
        with Session(engine) as session:
            run = session.get(IndexingRun, run_id)
            item = session.get(IndexingRunItem, item_id)
            state = session.get(DocumentIndexState, (document_id, config.configuration_id))
            assert run.status == "interrupted"
            assert item.status == "interrupted"
            assert state.status == "failed"
            assert state.error_code == "interrupted"
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_digest_change_keeps_old_collection_active_and_blocks_writes(settings, tmp_path):
    engine = create_database_engine(f"sqlite:///{tmp_path / 'digest-change.db'}")
    initialize_database(engine)
    first_document, first_chunk = _document(
        "doc-old-config", str(uuid.uuid4()), "old configuration content"
    )
    first_document_id = first_document.id
    with Session(engine) as session, session.begin():
        session.add(first_document)
        session.flush()
        session.add(first_chunk)

    embedding = FakeEmbeddingClient(_digest("first-model"))
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    manager = IndexingManager(
        engine,
        settings,
        embedding_client=embedding,
        qdrant_service=qdrant,
    )
    try:
        first_run, _ = await manager.create_document_run(first_document_id)
        await _wait_for_run(manager, first_run)
        with Session(engine) as session:
            old_state = (
                session.query(DocumentIndexState).filter_by(document_id=first_document_id).one()
            )
            old_configuration_id = old_state.configuration_id
            assert old_state.status == "indexed"

        new_document, new_chunk = _document(
            "doc-new-config", str(uuid.uuid4()), "new configuration content"
        )
        new_document_id = new_document.id
        with Session(engine) as session, session.begin():
            session.add(new_document)
            session.flush()
            session.add(new_chunk)
            mark_states_for_document_mutation(session, new_document)

        embedding.digest = _digest("second-model")
        second_run, _ = await manager.create_document_run(new_document_id)
        result = await _wait_for_run(manager, second_run)
        assert result["status"] == "failed"
        assert result["error_code"] == "embedding_configuration_changed"
        assert len(manager.qdrant.client.get_collections().collections) == 1
        active = await asyncio.to_thread(active_configuration, engine)
        assert active.configuration_id == old_configuration_id
        with Session(engine) as session:
            previous = session.get(DocumentIndexState, (first_document_id, old_configuration_id))
            next_state = (
                session.query(DocumentIndexState)
                .filter_by(
                    document_id=new_document_id,
                    configuration_id=active.configuration_id,
                )
                .one()
            )
            changed_state = (
                session.query(DocumentIndexState)
                .filter(
                    DocumentIndexState.document_id == new_document_id,
                    DocumentIndexState.configuration_id != active.configuration_id,
                )
                .one()
            )
            assert previous.status == "indexed"
            assert next_state.status == "pending"
            assert changed_state.status == "outdated"
    finally:
        await manager.shutdown()
        engine.dispose()


@pytest.mark.asyncio
async def test_failure_after_upsert_preserves_points_and_retry_finishes_cleanup(settings, tmp_path):
    class FailFirstCleanup(QdrantIndexService):
        should_fail = True

        async def delete_older_document_versions(
            self, config: EmbeddingConfiguration, document_id: str, current_version: int
        ) -> None:
            if self.should_fail:
                self.should_fail = False
                raise QdrantIndexError(
                    "vector_cleanup_pending", "Stale vectors remain pending cleanup."
                )
            await super().delete_older_document_versions(config, document_id, current_version)

    engine = create_database_engine(f"sqlite:///{tmp_path / 'upsert-crash.db'}")
    initialize_database(engine)
    document, chunk = _document("doc-crash", str(uuid.uuid4()), "persist before cleanup")
    document_id = document.id
    chunk_id = chunk.id
    with Session(engine) as session, session.begin():
        session.add(document)
        session.flush()
        session.add(chunk)

    qdrant = FailFirstCleanup(settings, client=QdrantClient(":memory:"))
    manager = IndexingManager(
        engine,
        settings,
        embedding_client=FakeEmbeddingClient(_digest("crash")),
        qdrant_service=qdrant,
    )
    try:
        first_run, _ = await manager.create_document_run(document_id)
        failed = await _wait_for_run(manager, first_run)
        assert failed["status"] == "failed"
        with Session(engine) as session:
            state = session.query(DocumentIndexState).filter_by(document_id=document_id).first()
            collection_name = session.get(
                EmbeddingConfigurationRow, state.configuration_id
            ).collection_name
            assert state.error_code == "vector_cleanup_pending"
        assert await qdrant.retrieve_points(collection_name, [point_id_for_chunk(chunk_id)])

        retry_run, selected = await manager.create_retry_run(reset_attempts=False)
        assert selected == 1
        recovered = await _wait_for_run(manager, retry_run)
        assert recovered["status"] == "succeeded"
        with Session(engine) as session:
            state = session.query(DocumentIndexState).filter_by(document_id=document_id).first()
            assert state.status == "indexed"
    finally:
        await manager.shutdown()
        engine.dispose()


def test_duplicate_run_retry_limits_and_reset_audit(tmp_path):
    engine = create_database_engine(f"sqlite:///{tmp_path / 'retry.db'}")
    initialize_database(engine)
    document, chunk = _document("doc-retry", str(uuid.uuid4()), "retry me")
    document_id = document.id
    with Session(engine) as session, session.begin():
        session.add(document)
        session.flush()
        session.add(chunk)

    config = create_embedding_configuration("nomic-embed-text", _digest("retry"), 2)
    try:
        run_id, _, _ = persist_document_run(engine, document_id, max_attempts=3)
        with pytest.raises(ActiveIndexingRunExists):
            persist_document_run(engine, document_id, max_attempts=3)
        activate_initial_configuration(engine, config, run_id)
        with Session(engine) as session, session.begin():
            run = session.get(IndexingRun, run_id)
            item = session.query(IndexingRunItem).filter_by(run_id=run_id).one()
            state = session.get(DocumentIndexState, (document_id, config.configuration_id))
            run.status = "failed"
            item.status = "failed"
            state.status = "failed"
            state.attempt_count = 3

        with pytest.raises(MaxAttemptsExceeded):
            persist_document_run(engine, document_id, max_attempts=3)
        _, selected, _ = persist_retry_run(
            engine,
            limit=10,
            max_attempts=3,
            reset_attempts=False,
        )
        assert selected == 0
        retry_id, selected, _ = persist_retry_run(
            engine,
            limit=10,
            max_attempts=3,
            reset_attempts=True,
        )
        assert selected == 1
        with Session(engine) as session:
            retry = session.get(IndexingRun, retry_id)
            item = session.query(IndexingRunItem).filter_by(run_id=retry_id).one()
            state = session.get(DocumentIndexState, (document_id, config.configuration_id))
            assert retry.reset_attempts_requested is True
            assert item.attempt_number == 1
            assert state.attempt_count == 0
            assert session.query(IndexingRun).count() == 3
    finally:
        engine.dispose()


def test_retry_recovers_failed_bootstrap_runs_without_an_active_configuration(tmp_path):
    engine = create_database_engine(f"sqlite:///{tmp_path / 'bootstrap-retry.db'}")
    initialize_database(engine)
    document, chunk = _document("doc-bootstrap-retry", str(uuid.uuid4()), "try again")
    document_id = document.id
    with Session(engine) as session, session.begin():
        session.add(document)
        session.flush()
        session.add(chunk)

    try:
        original_run, _, _ = persist_document_run(engine, document_id, max_attempts=3)
        with Session(engine) as session, session.begin():
            run = session.get(IndexingRun, original_run)
            item = session.query(IndexingRunItem).filter_by(run_id=original_run).one()
            run.status = "failed"
            item.status = "failed"

        retry_id, selected, _ = persist_retry_run(
            engine,
            limit=5,
            max_attempts=3,
            reset_attempts=False,
        )
        assert selected == 1
        with Session(engine) as session, session.begin():
            retry = session.get(IndexingRun, retry_id)
            item = session.query(IndexingRunItem).filter_by(run_id=retry_id).one()
            assert retry.configuration_id is None
            assert item.configuration_key == "bootstrap"
            assert item.attempt_number == 2
            retry.status = "failed"
            item.status = "failed"

        reset_id, selected, _ = persist_retry_run(
            engine,
            limit=5,
            max_attempts=3,
            reset_attempts=True,
        )
        assert selected == 1
        with Session(engine) as session, session.begin():
            reset = session.get(IndexingRun, reset_id)
            item = session.query(IndexingRunItem).filter_by(run_id=reset_id).one()
            assert reset.reset_attempts_requested is True
            assert item.attempt_number == 1
            item.status = "failed"
            reset.status = "failed"

        retry_after_reset, selected, _ = persist_retry_run(
            engine,
            limit=5,
            max_attempts=3,
            reset_attempts=False,
        )
        assert selected == 1
        with Session(engine) as session, session.begin():
            run = session.get(IndexingRun, retry_after_reset)
            item = session.query(IndexingRunItem).filter_by(run_id=retry_after_reset).one()
            assert item.attempt_number == 2
            run.status = "failed"
            item.status = "failed"

        final_retry, selected, _ = persist_retry_run(
            engine,
            limit=5,
            max_attempts=3,
            reset_attempts=False,
        )
        assert selected == 1
        with Session(engine) as session, session.begin():
            run = session.get(IndexingRun, final_retry)
            item = session.query(IndexingRunItem).filter_by(run_id=final_retry).one()
            assert item.attempt_number == 3
            run.status = "failed"
            item.status = "failed"

        _, selected, _ = persist_retry_run(
            engine,
            limit=5,
            max_attempts=3,
            reset_attempts=False,
        )
        assert selected == 0
        with pytest.raises(MaxAttemptsExceeded):
            persist_document_run(engine, document_id, max_attempts=3)
    finally:
        engine.dispose()


def test_indexed_state_compare_and_set_rejects_changed_document(tmp_path):
    engine = create_database_engine(f"sqlite:///{tmp_path / 'version-cas.db'}")
    initialize_database(engine)
    document, chunk = _document("doc-cas", str(uuid.uuid4()), "version one")
    document_id = document.id
    original_hash = document.content_hash
    with Session(engine) as session, session.begin():
        session.add(document)
        session.flush()
        session.add(chunk)

    config = create_embedding_configuration("nomic-embed-text", _digest("cas"), 2)
    try:
        run_id, _, _ = persist_document_run(engine, document_id, max_attempts=3)
        activate_initial_configuration(engine, config, run_id)
        with Session(engine) as session:
            item_id = session.query(IndexingRunItem.id).filter_by(run_id=run_id).scalar()
        start_index_item(engine, item_id, config)
        with Session(engine) as session, session.begin():
            changed = session.get(Document, document_id)
            changed.version = 2
            changed.content_hash = _digest("version two")

        assert not mark_item_indexed(
            engine,
            item_id,
            config,
            1,
            original_hash,
            datetime.now(UTC),
        )
        with Session(engine) as session:
            state = session.get(DocumentIndexState, (document_id, config.configuration_id))
            assert state.status == "outdated"
            assert state.document_version == 2
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_deletion_outbox_cleans_every_registered_collection(settings, tmp_path):
    class FailFirstDelete(QdrantIndexService):
        should_fail = True

        async def delete_document_points(self, collection_name: str, document_id: str) -> None:
            if self.should_fail:
                self.should_fail = False
                raise QdrantIndexError("qdrant_unavailable", "Qdrant is unavailable.")
            await super().delete_document_points(collection_name, document_id)

    engine = create_database_engine(f"sqlite:///{tmp_path / 'cleanup.db'}")
    initialize_database(engine)
    document, chunk = _document("doc-cleanup", str(uuid.uuid4()), "delete me")
    document_id = document.id
    chunk_id = chunk.id
    header = IndexingDocumentHeader(
        id=document_id,
        source_id=None,
        title=document.title,
        normalized_url=document.normalized_url,
        content_hash=document.content_hash,
        version=document.version,
        chunk_count=1,
        status="ready",
    )
    chunk_snapshot = ChunkSnapshot(
        id=chunk_id,
        chunk_index=chunk.chunk_index,
        text=chunk.text,
        content_hash=chunk.content_hash,
    )
    with Session(engine) as session, session.begin():
        session.add(document)
        session.flush()
        session.add(chunk)

    digest = _digest("cleanup-model")
    first_config = create_embedding_configuration("nomic-embed-text", digest, 2)
    second_config = create_embedding_configuration("nomic-embed-text", _digest("other"), 2)
    qdrant = FailFirstDelete(settings, client=QdrantClient(":memory:"))
    for config in (first_config, second_config):
        register_building_configuration(engine, config)
        await qdrant.ensure_bootstrap_collection(config)
        await qdrant.upsert_and_verify(config, header, [chunk_snapshot], [[0.1, 0.2]], "now")

    manager = IndexingManager(
        engine,
        settings,
        embedding_client=FakeEmbeddingClient(digest),
        qdrant_service=qdrant,
    )
    try:
        with Session(engine) as session, session.begin():
            schedule_vector_cleanup(session, document_id)
            session.delete(session.get(Document, document_id))
        with Session(engine) as session:
            assert session.query(VectorCleanupOutbox).count() == 1

        await manager.process_cleanup_once()
        with Session(engine) as session:
            cleanup = session.query(VectorCleanupOutbox).one()
            assert cleanup.processed_at is None
            assert cleanup.attempt_count == 1
            assert cleanup.last_error_code == "qdrant_unavailable"
        with Session(engine) as session, session.begin():
            cleanup = session.query(VectorCleanupOutbox).one()
            cleanup.next_attempt_at = utc_now()

        await manager.process_cleanup_once()
        with Session(engine) as session:
            cleanup = session.query(VectorCleanupOutbox).one()
            assert cleanup.processed_at is not None
            claim = session.get(DocumentVectorWorkClaim, document_id)
            assert claim is not None
            assert claim.owner_id is None
            assert claim.operation_state == VectorWorkOperationState.IDLE.value
            assert claim.fencing_token == 2
        for config in (first_config, second_config):
            assert not await qdrant.retrieve_points(
                config.collection_name, [point_id_for_chunk(chunk_id)]
            )
    finally:
        await manager.shutdown()
        engine.dispose()


@pytest.mark.asyncio
async def test_collection_lookup_failure_releases_cleanup_claim_for_retry(
    settings, tmp_path, monkeypatch
):
    engine = create_database_engine(f"sqlite:///{tmp_path / 'cleanup-lookup-failure.db'}")
    initialize_database(engine)
    document, chunk = _document("doc-lookup-cleanup", str(uuid.uuid4()), "delete me")
    document_id = document.id
    chunk_id = chunk.id
    header = IndexingDocumentHeader(
        id=document_id,
        source_id=None,
        title=document.title,
        normalized_url=document.normalized_url,
        content_hash=document.content_hash,
        version=document.version,
        chunk_count=1,
        status="ready",
    )
    chunk_snapshot = ChunkSnapshot(
        id=chunk.id,
        chunk_index=chunk.chunk_index,
        text=chunk.text,
        content_hash=chunk.content_hash,
    )
    with Session(engine) as session, session.begin():
        session.add(document)
        session.flush()
        session.add(chunk)

    config = create_embedding_configuration("cleanup-model", _digest("lookup"), 2)
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    register_building_configuration(engine, config)
    await qdrant.ensure_bootstrap_collection(config)
    await qdrant.upsert_and_verify(config, header, [chunk_snapshot], [[0.1, 0.2]], "now")
    real_collection_exists = qdrant.client.collection_exists
    real_delete = qdrant.client.delete
    delete_calls = 0
    lookup_failed = False
    errors = []

    def fail_first_lookup(collection_name):
        nonlocal lookup_failed
        if not lookup_failed:
            lookup_failed = True
            raise RuntimeError("temporary collection lookup failure")
        return real_collection_exists(collection_name)

    def count_delete_calls(*args, **kwargs):
        nonlocal delete_calls
        delete_calls += 1
        return real_delete(*args, **kwargs)

    monkeypatch.setattr(qdrant.client, "collection_exists", fail_first_lookup)
    monkeypatch.setattr(qdrant.client, "delete", count_delete_calls)
    real_delete_document_points = qdrant.delete_document_points

    async def record_cleanup_error(collection_name, target_document_id):
        try:
            await real_delete_document_points(collection_name, target_document_id)
        except QdrantIndexError as exc:
            errors.append((exc.outcome_uncertain, exc.write_completed))
            raise

    monkeypatch.setattr(qdrant, "delete_document_points", record_cleanup_error)
    manager = IndexingManager(
        engine,
        settings,
        embedding_client=FakeEmbeddingClient(_digest("lookup")),
        qdrant_service=qdrant,
    )
    try:
        with Session(engine) as session, session.begin():
            schedule_vector_cleanup(session, document_id)
            session.delete(session.get(Document, document_id))

        await manager.process_cleanup_once()
        with Session(engine) as session:
            outbox = session.query(VectorCleanupOutbox).one()
            claim = session.get(DocumentVectorWorkClaim, document_id)
            assert errors == [(False, False)]
            assert delete_calls == 0
            assert outbox.processed_at is None
            assert outbox.attempt_count == 1
            assert claim is not None
            assert claim.owner_id is None
            assert claim.operation_state == VectorWorkOperationState.IDLE.value
            assert claim.fencing_token == 1
        assert await qdrant.retrieve_points(config.collection_name, [point_id_for_chunk(chunk_id)])

        with Session(engine) as session, session.begin():
            outbox = session.query(VectorCleanupOutbox).one()
            outbox.next_attempt_at = utc_now()
        await manager.process_cleanup_once()

        with Session(engine) as session:
            outbox = session.query(VectorCleanupOutbox).one()
            claim = session.get(DocumentVectorWorkClaim, document_id)
            assert outbox.processed_at is not None
            assert claim is not None
            assert claim.owner_id is None
            assert claim.operation_state == VectorWorkOperationState.IDLE.value
            assert claim.fencing_token == 2
        assert delete_calls == 1
        assert not await qdrant.retrieve_points(
            config.collection_name, [point_id_for_chunk(chunk_id)]
        )
    finally:
        await manager.shutdown()
        engine.dispose()


@pytest.mark.asyncio
async def test_ambiguous_cleanup_delete_quarantines_claim(settings, tmp_path, monkeypatch):
    engine = create_database_engine(f"sqlite:///{tmp_path / 'cleanup-ambiguous.db'}")
    initialize_database(engine)
    document, chunk = _document("doc-ambiguous-cleanup", str(uuid.uuid4()), "delete me")
    document_id = document.id
    chunk_id = chunk.id
    header = IndexingDocumentHeader(
        id=document_id,
        source_id=None,
        title=document.title,
        normalized_url=document.normalized_url,
        content_hash=document.content_hash,
        version=document.version,
        chunk_count=1,
        status="ready",
    )
    chunk_snapshot = ChunkSnapshot(
        id=chunk.id,
        chunk_index=0,
        text=chunk.text,
        content_hash=chunk.content_hash,
    )
    with Session(engine) as session, session.begin():
        session.add(document)
        session.flush()
        session.add(chunk)

    config = create_embedding_configuration("cleanup-model", _digest("ambiguous"), 2)
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    register_building_configuration(engine, config)
    await qdrant.ensure_bootstrap_collection(config)
    await qdrant.upsert_and_verify(config, header, [chunk_snapshot], [[0.1, 0.2]], "now")
    real_delete = qdrant.client.delete
    delete_calls = 0
    errors = []

    def delete_then_lose_response(*args, **kwargs):
        nonlocal delete_calls
        delete_calls += 1
        real_delete(*args, **kwargs)
        raise RuntimeError("connection lost after delete may have completed")

    monkeypatch.setattr(qdrant.client, "delete", delete_then_lose_response)
    real_delete_document_points = qdrant.delete_document_points

    async def record_cleanup_error(collection_name, target_document_id):
        try:
            await real_delete_document_points(collection_name, target_document_id)
        except QdrantIndexError as exc:
            errors.append((exc.outcome_uncertain, exc.write_completed))
            raise

    monkeypatch.setattr(qdrant, "delete_document_points", record_cleanup_error)
    manager = IndexingManager(
        engine,
        settings,
        embedding_client=FakeEmbeddingClient(_digest("ambiguous")),
        qdrant_service=qdrant,
    )
    try:
        with Session(engine) as session, session.begin():
            schedule_vector_cleanup(session, document_id)
            session.delete(session.get(Document, document_id))

        await manager.process_cleanup_once()
        with Session(engine) as session:
            outbox = session.query(VectorCleanupOutbox).one()
            claim = session.get(DocumentVectorWorkClaim, document_id)
            assert errors == [(True, False)]
            assert outbox.processed_at is None
            assert outbox.attempt_count == 1
            assert claim is not None
            assert claim.owner_kind == "outbox"
            assert claim.operation_state == VectorWorkOperationState.UNCERTAIN.value
            assert claim.fencing_token == 1
        assert delete_calls == 1
        assert not await qdrant.retrieve_points(
            config.collection_name, [point_id_for_chunk(chunk_id)]
        )

        with Session(engine) as session, session.begin():
            session.query(VectorCleanupOutbox).one().next_attempt_at = utc_now()
        await manager.process_cleanup_once()
        with Session(engine) as session:
            outbox = session.query(VectorCleanupOutbox).one()
            claim = session.get(DocumentVectorWorkClaim, document_id)
            assert outbox.processed_at is None
            assert claim is not None
            assert claim.owner_kind == "outbox"
            assert claim.operation_state == VectorWorkOperationState.UNCERTAIN.value
            assert claim.fencing_token == 1
        assert delete_calls == 1
    finally:
        await manager.shutdown()
        engine.dispose()


@pytest.mark.asyncio
async def test_document_cleanup_safely_handles_missing_collection(settings):
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    try:
        await qdrant.delete_document_points("not-created", "document-id")
    finally:
        await qdrant.close()


@pytest.mark.asyncio
async def test_reconciliation_dry_run_and_repair(settings, tmp_path):
    engine = create_database_engine(f"sqlite:///{tmp_path / 'reconcile.db'}")
    initialize_database(engine)
    document, chunk = _document("doc-reconcile", str(uuid.uuid4()), "reconcile me")
    document_id = document.id
    chunk_id = chunk.id
    with Session(engine) as session, session.begin():
        session.add(document)
        session.flush()
        session.add(chunk)

    digest = _digest("reconcile-model")
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    manager = IndexingManager(
        engine,
        settings,
        embedding_client=FakeEmbeddingClient(digest),
        qdrant_service=qdrant,
    )
    try:
        run_id, _ = await manager.create_document_run(document_id)
        await _wait_for_run(manager, run_id)
        config = manager.qdrant.client.get_collections().collections
        assert len(config) == 1
        with Session(engine) as session:
            state = session.query(DocumentIndexState).filter_by(document_id=document_id).one()
            config_id = state.configuration_id
        snapshot = next(
            item
            for item in await asyncio.to_thread(registered_configurations, engine)
            if item.configuration_id == config_id
        )
        current_collection = snapshot.collection_name
        current_point_id = point_id_for_chunk(chunk_id)
        retired_config = create_embedding_configuration(
            "nomic-embed-text", _digest("retired-reconcile"), 3
        )
        register_building_configuration(engine, retired_config)
        await qdrant.ensure_bootstrap_collection(retired_config)
        with Session(engine) as session, session.begin():
            retired_row = session.get(EmbeddingConfigurationRow, retired_config.configuration_id)
            retired_row.lifecycle_state = "retired"

        await qdrant.delete_points_by_ids(current_collection, [current_point_id])
        stale_point_id = str(uuid.uuid4())
        orphan_point_id = str(uuid.uuid4())
        manager.qdrant.client.upsert(
            collection_name=current_collection,
            points=[
                qdrant_models.PointStruct(
                    id=stale_point_id,
                    vector=[0.1, 0.2, 0.3],
                    payload={
                        "document_id": document_id,
                        "chunk_id": "old-chunk",
                        "document_version": 0,
                        "content_hash": _digest("old"),
                        "embedding_configuration_id": config_id,
                    },
                ),
                qdrant_models.PointStruct(
                    id=orphan_point_id,
                    vector=[0.1, 0.2, 0.3],
                    payload={
                        "document_id": "deleted-document",
                        "chunk_id": "orphan",
                        "document_version": 1,
                        "content_hash": _digest("orphan"),
                        "embedding_configuration_id": config_id,
                    },
                ),
            ],
            wait=True,
        )

        report = await manager.reconcile(dry_run=True)
        assert report["collections_checked"] == 2
        assert report["orphaned_points"] == 1
        assert report["stale_version_points"] == 1
        assert report["missing_vectors"] == 1
        assert report["repaired_points"] == 0
        assert await qdrant.retrieve_points(current_collection, [stale_point_id, orphan_point_id])

        repaired = await manager.reconcile(dry_run=False)
        assert repaired["repaired_points"] == 2
        assert repaired["requeued_documents"] == 1
        assert not await qdrant.retrieve_points(
            current_collection, [stale_point_id, orphan_point_id]
        )
        with Session(engine) as session:
            state = session.get(DocumentIndexState, (document_id, config_id))
            assert state.status == "outdated"
    finally:
        await manager.shutdown()
        engine.dispose()


async def _wait_for_run(manager: IndexingManager, run_id: str) -> dict[str, object]:
    for _ in range(200):
        run = await manager.get_run(run_id)
        if run and run["status"] in {"succeeded", "failed", "interrupted"}:
            return run
        await asyncio.sleep(0.01)
    raise AssertionError("Indexing run did not reach a terminal state")


@pytest.mark.asyncio
@pytest.mark.skipif(
    not os.environ.get("ASTRA_TEST_QDRANT_URL"),
    reason="Set ASTRA_TEST_QDRANT_URL to enable Compose Qdrant integration tests",
)
async def test_optional_compose_qdrant_round_trip():
    url = os.environ["ASTRA_TEST_QDRANT_URL"]
    settings = Settings(qdrant_url=url)
    client = QdrantClient(url=url)
    service = QdrantIndexService(settings, client=client)
    config = create_embedding_configuration(
        "nomic-embed-text",
        hashlib.sha256(uuid.uuid4().bytes).hexdigest(),
        3,
    )
    chunk_id = str(uuid.uuid4())
    header = IndexingDocumentHeader(
        id="integration-document",
        source_id=None,
        title="Integration document",
        normalized_url="https://integration.example.test/",
        content_hash=_digest("integration document"),
        version=1,
        chunk_count=1,
        status="ready",
    )
    chunk = ChunkSnapshot(
        id=chunk_id,
        chunk_index=0,
        text="integration chunk",
        content_hash=_digest("integration chunk"),
    )
    collection_created = False
    try:
        await service.ensure_bootstrap_collection(config)
        collection_created = True
        await service.upsert_and_verify(config, header, [chunk], [[0.1, 0.2, 0.3]], "now")
        assert await service.reusable_vectors(config, [chunk.content_hash])
    finally:
        if collection_created:
            await asyncio.to_thread(client.delete_collection, config.collection_name)
        await service.close()
