from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import struct
import uuid
from collections.abc import Sequence
from typing import Any

from qdrant_client import QdrantClient, models
from qdrant_client.http.models import Distance, PayloadSchemaType

from app.core.config import Settings
from app.services.embedding import EmbeddingConfiguration
from app.services.indexing_persistence import ChunkSnapshot, IndexingDocumentHeader

logger = logging.getLogger("astra.indexing.qdrant")


class QdrantIndexError(Exception):
    def __init__(
        self,
        code: str,
        message: str,
        *,
        write_completed: bool = False,
        outcome_uncertain: bool = False,
    ) -> None:
        self.code = code
        self.message = message
        self.write_completed = write_completed
        self.outcome_uncertain = outcome_uncertain
        super().__init__(message)


def point_id_for_chunk(chunk_id: str) -> str:
    try:
        return str(uuid.UUID(chunk_id))
    except (ValueError, AttributeError):
        return str(uuid.uuid5(uuid.NAMESPACE_URL, f"astra-knowledge-chunk:{chunk_id}"))


def _checked_vector(vector: Any, dimension: int) -> list[float] | None:
    if not isinstance(vector, list) or len(vector) != dimension:
        return None
    result: list[float] = []
    for value in vector:
        if isinstance(value, bool) or not isinstance(value, int | float):
            return None
        numeric = float(value)
        if not math.isfinite(numeric):
            return None
        result.append(numeric)
    return result


def _float32(value: float) -> float | None:
    try:
        return struct.unpack("!f", struct.pack("!f", value))[0]
    except OverflowError:
        return None


def _vectors_match(
    expected: Sequence[float],
    actual: Any,
    dimension: int,
    distance: str,
) -> bool:
    checked_actual = _checked_vector(actual, dimension)
    if checked_actual is None or len(expected) != dimension:
        return False
    expected_float32 = [_float32(value) for value in expected]
    if any(value is None or not math.isfinite(value) for value in expected_float32):
        return False
    rounded_expected = [float(value) for value in expected_float32]
    if distance == "cosine":
        expected_norm = math.sqrt(sum(value * value for value in rounded_expected))
        actual_norm = math.sqrt(sum(value * value for value in checked_actual))
        if expected_norm == 0 or actual_norm == 0:
            if expected_norm != actual_norm:
                return False
        else:
            rounded_expected = [value / expected_norm for value in rounded_expected]
            checked_actual = [value / actual_norm for value in checked_actual]
    elif distance not in {"dot", "euclid"}:
        return False
    return all(
        math.isclose(expected_value, actual_value, rel_tol=1e-6, abs_tol=1e-6)
        for expected_value, actual_value in zip(rounded_expected, checked_actual, strict=True)
    )


class QdrantIndexService:
    def __init__(
        self,
        settings: Settings,
        *,
        client: QdrantClient | None = None,
    ) -> None:
        self.settings = settings
        self.client = client or QdrantClient(
            url=settings.qdrant_url,
            timeout=settings.qdrant_timeout_seconds,
        )

    async def close(self) -> None:
        await asyncio.to_thread(self.client.close)

    async def collection_exists(self, collection_name: str) -> bool:
        try:
            return await asyncio.to_thread(self.client.collection_exists, collection_name)
        except Exception:
            logger.warning(
                "Qdrant collection lookup failed",
                extra={"error_code": "qdrant_unavailable"},
            )
            raise QdrantIndexError("qdrant_unavailable", "Qdrant is unavailable.") from None

    async def ensure_bootstrap_collection(self, config: EmbeddingConfiguration) -> None:
        try:
            exists = await asyncio.to_thread(self.client.collection_exists, config.collection_name)
            if not exists:
                await asyncio.to_thread(
                    self.client.create_collection,
                    collection_name=config.collection_name,
                    vectors_config=models.VectorParams(
                        size=config.vector_dimension,
                        distance=Distance.COSINE,
                    ),
                )
            await self._validate_collection(config)
            await self._ensure_payload_indexes(config.collection_name)
        except QdrantIndexError:
            raise
        except Exception:
            logger.warning(
                "Qdrant bootstrap collection operation failed",
                extra={"error_code": "qdrant_unavailable"},
            )
            raise QdrantIndexError("qdrant_unavailable", "Qdrant is unavailable.") from None

    async def validate_active_collection(self, config: EmbeddingConfiguration) -> None:
        try:
            exists = await asyncio.to_thread(self.client.collection_exists, config.collection_name)
            if not exists:
                raise QdrantIndexError(
                    "qdrant_collection_incompatible",
                    "The active Qdrant collection is missing or incompatible.",
                )
            await self._validate_collection(config)
            await self._ensure_payload_indexes(config.collection_name)
        except QdrantIndexError:
            raise
        except Exception:
            logger.warning(
                "Qdrant active collection validation failed",
                extra={"error_code": "qdrant_unavailable"},
            )
            raise QdrantIndexError("qdrant_unavailable", "Qdrant is unavailable.") from None

    async def _validate_collection(self, config: EmbeddingConfiguration) -> None:
        info = await asyncio.to_thread(self.client.get_collection, config.collection_name)
        vectors = info.config.params.vectors
        if (
            not isinstance(vectors, models.VectorParams)
            or vectors.size != config.vector_dimension
            or vectors.distance != Distance.COSINE
        ):
            raise QdrantIndexError(
                "qdrant_collection_incompatible",
                "The existing Qdrant collection does not match the embedding configuration.",
            )

    async def _ensure_payload_indexes(self, collection_name: str) -> None:
        schemas = {
            "document_id": PayloadSchemaType.KEYWORD,
            "chunk_id": PayloadSchemaType.KEYWORD,
            "content_hash": PayloadSchemaType.KEYWORD,
            "embedding_configuration_id": PayloadSchemaType.KEYWORD,
            "document_version": PayloadSchemaType.INTEGER,
        }
        for field_name, schema in schemas.items():
            await asyncio.to_thread(
                self.client.create_payload_index,
                collection_name=collection_name,
                field_name=field_name,
                field_schema=schema,
                wait=True,
            )

    async def reusable_vectors(
        self,
        config: EmbeddingConfiguration,
        hashes: Sequence[str],
    ) -> dict[str, list[float]]:
        remaining = set(hashes)
        found: dict[str, list[float]] = {}
        offset: Any | None = None
        while remaining:
            try:
                points, next_offset = await asyncio.to_thread(
                    self.client.scroll,
                    collection_name=config.collection_name,
                    scroll_filter=models.Filter(
                        must=[
                            models.FieldCondition(
                                key="content_hash", match=models.MatchAny(any=sorted(remaining))
                            ),
                            models.FieldCondition(
                                key="embedding_configuration_id",
                                match=models.MatchValue(value=config.configuration_id),
                            ),
                        ]
                    ),
                    limit=256,
                    offset=offset,
                    with_payload=[
                        "content_hash",
                        "embedding_configuration_id",
                        "embedding_model",
                        "chunk_id",
                        "document_id",
                        "document_version",
                        "text",
                    ],
                    with_vectors=True,
                )
            except Exception:
                logger.warning(
                    "Qdrant vector reuse lookup failed",
                    extra={"error_code": "qdrant_unavailable"},
                )
                raise QdrantIndexError("qdrant_unavailable", "Qdrant is unavailable.") from None
            for point in points:
                payload = point.payload or {}
                content_hash = payload.get("content_hash")
                if (
                    not isinstance(content_hash, str)
                    or content_hash not in remaining
                    or payload.get("embedding_configuration_id") != config.configuration_id
                    or payload.get("embedding_model") != config.model_name
                    or not isinstance(payload.get("chunk_id"), str)
                    or not isinstance(payload.get("document_id"), str)
                    or isinstance(payload.get("document_version"), bool)
                    or not isinstance(payload.get("document_version"), int)
                ):
                    continue
                text = payload.get("text")
                if (
                    not isinstance(text, str)
                    or hashlib.sha256(text.encode()).hexdigest() != content_hash
                ):
                    continue
                vector = _checked_vector(point.vector, config.vector_dimension)
                if vector is None:
                    continue
                found[content_hash] = vector
                remaining.discard(content_hash)
            if not next_offset:
                break
            offset = next_offset
        return found

    async def upsert_and_verify(
        self,
        config: EmbeddingConfiguration,
        header: IndexingDocumentHeader,
        chunks: Sequence[ChunkSnapshot],
        vectors: Sequence[Sequence[float]],
        indexed_at: str,
        *,
        retry_upsert_once: bool = False,
    ) -> None:
        if len(chunks) != len(vectors):
            raise QdrantIndexError(
                "vector_upsert_failed", "The vector batch does not match its chunk batch."
            )
        points = []
        try:
            distance = json.loads(config.configuration_json)["distance"]
        except (KeyError, TypeError, json.JSONDecodeError):
            distance = None
        if distance not in {"cosine", "dot", "euclid"}:
            raise QdrantIndexError(
                "qdrant_collection_incompatible",
                "The embedding configuration has an unsupported vector distance.",
            )
        expected: dict[str, tuple[str, str, str, list[float]]] = {}
        for chunk, vector in zip(chunks, vectors, strict=True):
            checked = _checked_vector(list(vector), config.vector_dimension)
            if checked is None:
                raise QdrantIndexError(
                    "dimension_mismatch", "The embedding vector has an invalid dimension or value."
                )
            point_id = point_id_for_chunk(chunk.id)
            payload: dict[str, Any] = {
                "document_id": header.id,
                "chunk_id": chunk.id,
                "document_title": header.title,
                "normalized_url": header.normalized_url,
                "chunk_index": chunk.chunk_index,
                "document_version": header.version,
                "content_hash": chunk.content_hash,
                "embedding_configuration_id": config.configuration_id,
                "embedding_model": config.model_name,
                "indexed_at": indexed_at,
                "text": chunk.text,
            }
            if header.source_id:
                payload["source_id"] = header.source_id
            points.append(models.PointStruct(id=point_id, vector=checked, payload=payload))
            expected[point_id] = (chunk.id, chunk.content_hash, chunk.text, checked)
        for attempt in range(2 if retry_upsert_once else 1):
            try:
                await asyncio.to_thread(
                    self.client.upsert,
                    collection_name=config.collection_name,
                    points=points,
                    wait=True,
                )
                break
            except Exception:
                if attempt + 1 == (2 if retry_upsert_once else 1):
                    logger.warning(
                        "Qdrant vector upsert failed",
                        extra={"error_code": "vector_upsert_failed"},
                    )
                    raise QdrantIndexError(
                        "vector_upsert_failed", "Qdrant could not persist the vector batch."
                    ) from None
        try:
            stored = await asyncio.to_thread(
                self.client.retrieve,
                collection_name=config.collection_name,
                ids=list(expected),
                with_payload=True,
                with_vectors=True,
            )
        except Exception:
            logger.warning(
                "Qdrant vector upsert or verification failed",
                extra={"error_code": "vector_upsert_failed"},
            )
            raise QdrantIndexError(
                "vector_upsert_failed",
                "Qdrant could not verify the persisted vector batch.",
                write_completed=True,
            ) from None
        by_id = {str(point.id): point for point in stored}
        for point_id, (chunk_id, content_hash, text, vector) in expected.items():
            point = by_id.get(point_id)
            payload = point.payload if point else None
            if (
                point is None
                or not payload
                or payload.get("document_id") != header.id
                or payload.get("chunk_id") != chunk_id
                or payload.get("document_version") != header.version
                or payload.get("content_hash") != content_hash
                or payload.get("embedding_configuration_id") != config.configuration_id
                or payload.get("embedding_model") != config.model_name
                or payload.get("text") != text
                or not _vectors_match(vector, point.vector, config.vector_dimension, distance)
            ):
                raise QdrantIndexError(
                    "vector_upsert_failed",
                    "Qdrant did not confirm every vector in the batch.",
                    write_completed=True,
                )

    async def delete_older_document_versions(
        self, config: EmbeddingConfiguration, document_id: str, current_version: int
    ) -> None:
        try:
            await asyncio.to_thread(
                self.client.delete,
                collection_name=config.collection_name,
                points_selector=models.FilterSelector(
                    filter=models.Filter(
                        must=[
                            models.FieldCondition(
                                key="document_id",
                                match=models.MatchValue(value=document_id),
                            ),
                            models.FieldCondition(
                                key="embedding_configuration_id",
                                match=models.MatchValue(value=config.configuration_id),
                            ),
                            models.FieldCondition(
                                key="document_version",
                                range=models.Range(lt=current_version),
                            ),
                        ]
                    )
                ),
                wait=True,
            )
        except Exception:
            logger.warning(
                "Qdrant stale vector cleanup failed",
                extra={"error_code": "vector_cleanup_pending"},
            )
            raise QdrantIndexError(
                "vector_cleanup_pending",
                "Stale vectors remain pending cleanup.",
                write_completed=False,
                outcome_uncertain=True,
            ) from None

    async def delete_document_points(self, collection_name: str, document_id: str) -> None:
        try:
            exists = await asyncio.to_thread(self.client.collection_exists, collection_name)
        except Exception:
            logger.warning(
                "Qdrant collection lookup before document cleanup failed",
                extra={"error_code": "qdrant_unavailable"},
            )
            raise QdrantIndexError(
                "qdrant_unavailable",
                "Qdrant is unavailable.",
                outcome_uncertain=False,
            ) from None
        if not exists:
            return
        try:
            await asyncio.to_thread(
                self.client.delete,
                collection_name=collection_name,
                points_selector=models.FilterSelector(
                    filter=models.Filter(
                        must=[
                            models.FieldCondition(
                                key="document_id",
                                match=models.MatchValue(value=document_id),
                            )
                        ]
                    )
                ),
                wait=True,
            )
        except Exception:
            logger.warning(
                "Qdrant document vector cleanup failed",
                extra={"error_code": "qdrant_unavailable"},
            )
            raise QdrantIndexError(
                "qdrant_unavailable",
                "Qdrant is unavailable.",
                outcome_uncertain=True,
            ) from None

    async def delete_points_by_ids(self, collection_name: str, point_ids: Sequence[str]) -> None:
        if not point_ids:
            return
        try:
            await asyncio.to_thread(
                self.client.delete,
                collection_name=collection_name,
                points_selector=models.PointIdsList(points=list(point_ids)),
                wait=True,
            )
        except Exception:
            logger.warning(
                "Qdrant point deletion failed",
                extra={"error_code": "qdrant_unavailable"},
            )
            raise QdrantIndexError("qdrant_unavailable", "Qdrant is unavailable.") from None

    async def scroll_points(
        self,
        collection_name: str,
        *,
        offset: Any | None = None,
        limit: int = 128,
        with_vectors: bool = False,
    ) -> tuple[list[models.Record], Any | None]:
        try:
            return await asyncio.to_thread(
                self.client.scroll,
                collection_name=collection_name,
                offset=offset,
                limit=limit,
                with_payload=[
                    "document_id",
                    "chunk_id",
                    "document_version",
                    "content_hash",
                    "embedding_configuration_id",
                ],
                with_vectors=with_vectors,
            )
        except Exception:
            logger.warning("Qdrant point scan failed", extra={"error_code": "qdrant_unavailable"})
            raise QdrantIndexError("qdrant_unavailable", "Qdrant is unavailable.") from None

    async def retrieve_points(
        self, collection_name: str, point_ids: Sequence[str]
    ) -> list[models.Record]:
        if not point_ids:
            return []
        try:
            return await asyncio.to_thread(
                self.client.retrieve,
                collection_name=collection_name,
                ids=list(point_ids),
                with_payload=True,
                with_vectors=False,
            )
        except Exception:
            logger.warning(
                "Qdrant point retrieval failed",
                extra={"error_code": "qdrant_unavailable"},
            )
            raise QdrantIndexError("qdrant_unavailable", "Qdrant is unavailable.") from None

    async def health(self) -> bool:
        try:
            await asyncio.to_thread(self.client.get_collections)
            return True
        except Exception:
            return False

    async def collection_names(self) -> set[str]:
        try:
            response = await asyncio.to_thread(self.client.get_collections)
            return {collection.name for collection in response.collections}
        except Exception:
            logger.warning(
                "Qdrant collection list failed",
                extra={"error_code": "qdrant_unavailable"},
            )
            raise QdrantIndexError("qdrant_unavailable", "Qdrant is unavailable.") from None


def payload_indexes() -> dict[str, PayloadSchemaType]:
    return {
        "document_id": PayloadSchemaType.KEYWORD,
        "chunk_id": PayloadSchemaType.KEYWORD,
        "content_hash": PayloadSchemaType.KEYWORD,
        "embedding_configuration_id": PayloadSchemaType.KEYWORD,
        "document_version": PayloadSchemaType.INTEGER,
    }
