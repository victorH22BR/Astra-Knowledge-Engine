import hashlib
from types import SimpleNamespace

import pytest
from qdrant_client import QdrantClient

from app.services.embedding import create_embedding_configuration
from app.services.indexing_persistence import ChunkSnapshot, IndexingDocumentHeader
from app.services.qdrant_index import (
    QdrantIndexError,
    QdrantIndexService,
    _vectors_match,
    point_id_for_chunk,
)


@pytest.mark.asyncio
async def test_qdrant_verification_accepts_exact_and_cosine_normalized_vectors(settings):
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    config = create_embedding_configuration("verification-model", "c" * 64, 2)
    header = _header()
    chunk = _chunk()
    try:
        await qdrant.ensure_bootstrap_collection(config)
        await qdrant.upsert_and_verify(config, header, [chunk], [[1.0, 0.0]], "now")
        exact = qdrant.client.retrieve(
            config.collection_name,
            ids=[point_id_for_chunk(chunk.id)],
            with_vectors=True,
        )[0]
        assert exact.vector == pytest.approx([1.0, 0.0])
        await qdrant.upsert_and_verify(config, header, [chunk], [[3.0, 4.0]], "now")
        stored = qdrant.client.retrieve(
            config.collection_name,
            ids=[point_id_for_chunk(chunk.id)],
            with_vectors=True,
        )[0]
        assert stored.vector == pytest.approx([0.6, 0.8])
    finally:
        await qdrant.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "vector,payload_change",
    [
        ([4.0, 3.0], False),
        ([1.0], False),
        ([float("nan"), 1.0], False),
        ([float("inf"), 1.0], False),
        (None, False),
        ([3.0, 4.0], True),
    ],
)
async def test_qdrant_verification_rejects_mismatched_persisted_points(
    settings, monkeypatch, vector, payload_change
):
    qdrant = QdrantIndexService(settings, client=QdrantClient(":memory:"))
    config = create_embedding_configuration("verification-model", "d" * 64, 2)
    header = _header()
    chunk = _chunk()
    await qdrant.ensure_bootstrap_collection(config)
    retrieve = qdrant.client.retrieve

    def altered_retrieve(*args, **kwargs):
        stored = retrieve(*args, **kwargs)
        point = stored[0]
        payload = dict(point.payload)
        if payload_change:
            payload["document_version"] += 1
        return [
            SimpleNamespace(
                id=point.id,
                payload=payload,
                vector=vector,
            )
        ]

    monkeypatch.setattr(qdrant.client, "retrieve", altered_retrieve)
    try:
        with pytest.raises(QdrantIndexError, match="did not confirm"):
            await qdrant.upsert_and_verify(config, header, [chunk], [[3.0, 4.0]], "now")
    finally:
        await qdrant.close()


def test_vector_match_uses_metric_semantics_and_float32_tolerance():
    assert _vectors_match([0.1, 0.2], [0.10000001, 0.19999999], 2, "dot")
    assert not _vectors_match([1.0, 2.0], [2.0, 4.0], 2, "dot")
    assert _vectors_match([1.0, 2.0], [2.0, 4.0], 2, "cosine")
    assert not _vectors_match([1.0, 2.0], [1.0, 2.1], 2, "euclid")
    assert not _vectors_match([1.0, 2.0], [1.0, 2.0], 1, "cosine")


def _header() -> IndexingDocumentHeader:
    return IndexingDocumentHeader(
        id="document-id",
        source_id=None,
        title="title",
        normalized_url="https://example.test/document",
        content_hash=hashlib.sha256(b"text").hexdigest(),
        version=1,
        chunk_count=1,
        status="ready",
    )


def _chunk() -> ChunkSnapshot:
    return ChunkSnapshot(
        id="chunk-id",
        chunk_index=0,
        text="text",
        content_hash=hashlib.sha256(b"text").hexdigest(),
    )
