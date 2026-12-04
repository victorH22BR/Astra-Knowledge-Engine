from __future__ import annotations

import asyncio
import hashlib
import logging
import math
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from typing import Any

from app.core.config import Settings
from app.db.database import Engine
from app.db.models import (
    CollectionLifecycle,
    VectorWorkOperationKind,
    VectorWorkOwnerKind,
)
from app.services.embedding import (
    DIMENSION_PROBE,
    EmbeddingConfiguration,
    EmbeddingError,
    ModelDigest,
    OllamaEmbeddingClient,
    create_embedding_configuration,
    prefix_strategy_for_model,
)
from app.services.indexing_persistence import (
    ActiveConfigurationExists,
    ChunkSnapshot,
    ConfigurationSnapshot,
    IndexingDocumentHeader,
    activate_initial_configuration,
    active_configuration,
    cleanup_counts,
    complete_cleanup,
    configuration_for_digest,
    create_batch_run,
    create_document_run,
    create_reconcile_run,
    create_retry_run,
    due_cleanup_work,
    fail_cleanup,
    finish_reconcile_run,
    finish_run,
    get_indexing_run,
    global_indexing_counts,
    load_chunk_page,
    lookup_document_versions,
    mark_item_indexed,
    mark_item_outdated,
    mark_reconcile_missing_vectors,
    read_document_header,
    reconciliation_documents,
    record_chunk_progress,
    record_configuration_change,
    record_item_failure,
    recover_interrupted_indexing,
    register_building_configuration,
    registered_configurations,
    run_item_ids,
    set_configuration_lifecycle,
    start_index_item,
)
from app.services.migration_persistence import (
    VectorWorkClaimLost,
    VectorWorkClaimUncertain,
    acquire_vector_work_claim,
    complete_vector_work_claim,
    mark_vector_work_in_flight,
    mark_vector_work_uncertain,
    release_vector_work_claim,
    renew_vector_work_claim,
)
from app.services.qdrant_index import (
    QdrantIndexError,
    QdrantIndexService,
    point_id_for_chunk,
)

logger = logging.getLogger("astra.indexing")


class IndexingServiceError(Exception):
    def __init__(self, code: str, message: str, status_code: int = 503) -> None:
        self.code = code
        self.message = message
        self.status_code = status_code
        super().__init__(message)


async def index_document_chunk_batch(
    embedding: OllamaEmbeddingClient,
    qdrant: QdrantIndexService,
    config: EmbeddingConfiguration,
    header: IndexingDocumentHeader,
    chunks: Sequence[ChunkSnapshot],
    *,
    model_name: str | None = None,
    verify_digest: Callable[[], Awaitable[None]] | None = None,
    verify_before_embed: bool = False,
    before_upsert: Callable[[], Awaitable[None]] | None = None,
    after_upsert: Callable[[bool], Awaitable[None]] | None = None,
    inference_semaphore: asyncio.Semaphore | None = None,
    retry_upsert_once: bool = False,
) -> tuple[int, int]:
    reusable = await qdrant.reusable_vectors(config, [chunk.content_hash for chunk in chunks])
    vectors: list[list[float] | None] = [reusable.get(chunk.content_hash) for chunk in chunks]
    missing_indexes = [index for index, vector in enumerate(vectors) if vector is None]
    if missing_indexes:
        if verify_digest and verify_before_embed:
            await verify_digest()
        inputs = [chunks[index].text for index in missing_indexes]
        if model_name is None:
            if inference_semaphore:
                async with inference_semaphore:
                    generated = await embedding.embed(
                        inputs,
                        document_prefix=config.document_prefix,
                        expected_dimension=config.vector_dimension,
                    )
            else:
                generated = await embedding.embed(
                    inputs,
                    document_prefix=config.document_prefix,
                    expected_dimension=config.vector_dimension,
                )
        else:
            if inference_semaphore:
                async with inference_semaphore:
                    generated = await embedding.embed(
                        inputs,
                        document_prefix=config.document_prefix,
                        expected_dimension=config.vector_dimension,
                        model_name=model_name,
                    )
            else:
                generated = await embedding.embed(
                    inputs,
                    document_prefix=config.document_prefix,
                    expected_dimension=config.vector_dimension,
                    model_name=model_name,
                )
        for index, vector in zip(missing_indexes, generated, strict=True):
            vectors[index] = vector
        if verify_digest:
            await verify_digest()

    materialized_vectors = [vector for vector in vectors if vector is not None]
    if len(materialized_vectors) != len(chunks) or any(
        len(vector) != config.vector_dimension
        or any(
            isinstance(value, bool)
            or not isinstance(value, int | float)
            or not math.isfinite(float(value))
            for value in vector
        )
        for vector in materialized_vectors
    ):
        raise QdrantIndexError(
            "dimension_mismatch", "The embedding vector has an invalid dimension or value."
        )
    if before_upsert:
        await before_upsert()
    try:
        await qdrant.upsert_and_verify(
            config,
            header,
            chunks,
            materialized_vectors,
            datetime.now(UTC).isoformat(),
            retry_upsert_once=retry_upsert_once,
        )
    except QdrantIndexError as exc:
        if after_upsert:
            await after_upsert(exc.write_completed)
        raise
    else:
        if after_upsert:
            await after_upsert(True)
    return len(missing_indexes), len(chunks) - len(missing_indexes)


def _as_embedding_configuration(
    snapshot: ConfigurationSnapshot,
) -> EmbeddingConfiguration:
    if snapshot.vector_dimension is None:
        raise IndexingServiceError(
            "qdrant_collection_incompatible",
            "The registered embedding configuration is incomplete.",
        )
    config = create_embedding_configuration(
        snapshot.model_name,
        snapshot.model_digest,
        snapshot.vector_dimension,
        prefix_strategy=snapshot.prefix_strategy,
    )
    if config.configuration_id != snapshot.configuration_id:
        raise IndexingServiceError(
            "qdrant_collection_incompatible",
            "The registered embedding configuration is inconsistent.",
        )
    return config


class IndexingManager:
    def __init__(
        self,
        engine: Engine,
        settings: Settings,
        *,
        embedding_client: OllamaEmbeddingClient | None = None,
        qdrant_service: QdrantIndexService | None = None,
    ) -> None:
        self.engine = engine
        self.settings = settings
        self.embedding = embedding_client or OllamaEmbeddingClient(settings)
        self.qdrant = qdrant_service or QdrantIndexService(settings)
        self._semaphore = asyncio.Semaphore(settings.indexing_concurrency)
        self._bootstrap_lock = asyncio.Lock()
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._cleanup_task: asyncio.Task[None] | None = None
        self._shutdown_event = asyncio.Event()
        self._status_cache: tuple[float, dict[str, object]] | None = None

    @property
    def inference_semaphore(self) -> asyncio.Semaphore:
        return self._semaphore

    async def recover_interrupted(self) -> int:
        return await asyncio.to_thread(recover_interrupted_indexing, self.engine)

    async def start_cleanup_worker(self) -> None:
        if self._cleanup_task is None:
            self._cleanup_task = asyncio.create_task(self._cleanup_loop())

    async def shutdown(self) -> None:
        self._shutdown_event.set()
        if self._cleanup_task:
            await self._cleanup_task
        tasks = list(self._tasks.values())
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self.qdrant.close()

    def submit(self, run_id: str) -> None:
        task = self._tasks.get(run_id)
        if task and not task.done():
            return
        task = asyncio.create_task(self._execute_run(run_id), name=f"indexing-{run_id}")
        self._tasks[run_id] = task
        task.add_done_callback(lambda _task, current_id=run_id: self._tasks.pop(current_id, None))

    async def create_document_run(self, document_id: str) -> tuple[str, int]:
        try:
            run_id, count, _ = await asyncio.to_thread(
                create_document_run,
                self.engine,
                document_id,
                max_attempts=self.settings.indexing_max_attempts,
            )
        except Exception as exc:
            from app.services.indexing_persistence import (
                ActiveIndexingRunExists,
                IndexingDocumentMissing,
                IndexingDocumentUnavailable,
                MaxAttemptsExceeded,
            )

            if isinstance(exc, ActiveIndexingRunExists):
                raise IndexingServiceError(
                    "indexing_already_active",
                    "Indexing is already active for this document.",
                    409,
                ) from None
            if isinstance(exc, IndexingDocumentMissing):
                raise IndexingServiceError("not_found", "Document not found.", 404) from None
            if isinstance(exc, IndexingDocumentUnavailable):
                raise IndexingServiceError(
                    "document_unavailable", "This document is not eligible for indexing.", 409
                ) from None
            if isinstance(exc, MaxAttemptsExceeded):
                raise IndexingServiceError(
                    "max_attempts_exceeded",
                    "This document reached the indexing attempt limit. "
                    "Use retry with reset attempts to continue.",
                    409,
                ) from None
            raise
        self.submit(run_id)
        return run_id, count

    async def create_batch_run(self) -> tuple[str, int]:
        run_id, count, _ = await asyncio.to_thread(
            create_batch_run,
            self.engine,
            limit=self.settings.indexing_max_documents,
            max_attempts=self.settings.indexing_max_attempts,
        )
        if count:
            self.submit(run_id)
        return run_id, count

    async def create_retry_run(self, *, reset_attempts: bool) -> tuple[str, int]:
        run_id, count, _ = await asyncio.to_thread(
            create_retry_run,
            self.engine,
            limit=self.settings.indexing_max_documents,
            max_attempts=self.settings.indexing_max_attempts,
            reset_attempts=reset_attempts,
        )
        if count:
            self.submit(run_id)
        return run_id, count

    async def _configuration_for_run(self, run_id: str) -> tuple[EmbeddingConfiguration, bool]:
        try:
            digest = await self.embedding.get_model_digest(force_refresh=True)
        except EmbeddingError:
            raise

        current = await asyncio.to_thread(active_configuration, self.engine)
        if current is None:
            async with self._bootstrap_lock:
                current = await asyncio.to_thread(active_configuration, self.engine)
                if current is None:
                    return await self._bootstrap_configuration(digest, run_id)

        if current.model_name != digest.model_name.lower() or current.model_digest != digest.digest:
            config = await self._discover_configuration(digest)
            await asyncio.to_thread(record_configuration_change, self.engine, config, run_id)
            raise IndexingServiceError(
                "embedding_configuration_changed",
                "The installed embedding model changed. The previous index remains active; "
                "explicit migration is required.",
                409,
            )

        config = _as_embedding_configuration(current)
        await self.qdrant.validate_active_collection(config)
        return config, False

    async def _bootstrap_configuration(
        self, digest: ModelDigest, run_id: str
    ) -> tuple[EmbeddingConfiguration, bool]:
        config = await self._discover_configuration(digest)
        await asyncio.to_thread(register_building_configuration, self.engine, config)
        try:
            await self.qdrant.ensure_bootstrap_collection(config)
            await asyncio.to_thread(activate_initial_configuration, self.engine, config, run_id)
        except ActiveConfigurationExists:
            current = await asyncio.to_thread(active_configuration, self.engine)
            if current is None:
                raise IndexingServiceError(
                    "embedding_configuration_changed",
                    "The active embedding configuration changed. Start a new indexing run.",
                    409,
                ) from None
            if (
                current.model_name != digest.model_name.lower()
                or current.model_digest != digest.digest
                or current.configuration_id != config.configuration_id
            ):
                replacement = await self._discover_configuration(digest)
                await asyncio.to_thread(
                    record_configuration_change, self.engine, replacement, run_id
                )
                raise IndexingServiceError(
                    "embedding_configuration_changed",
                    "The installed embedding model changed. The previous index remains active; "
                    "explicit migration is required.",
                    409,
                ) from None
            config = _as_embedding_configuration(current)
            await self.qdrant.validate_active_collection(config)
            return config, False
        except QdrantIndexError as exc:
            await asyncio.to_thread(
                set_configuration_lifecycle,
                self.engine,
                config.configuration_id,
                CollectionLifecycle.FAILED.value,
                error_code=exc.code,
            )
            raise IndexingServiceError(exc.code, exc.message) from None
        return config, True

    async def _discover_configuration(self, digest: ModelDigest) -> EmbeddingConfiguration:
        registered = await asyncio.to_thread(
            configuration_for_digest,
            self.engine,
            digest.model_name,
            digest.digest,
        )
        if registered and registered.vector_dimension is not None:
            config = _as_embedding_configuration(registered)
            return config
        strategy, document_prefix, _ = prefix_strategy_for_model(digest.model_name)
        try:
            probe_vectors = await self.embedding.embed(
                [DIMENSION_PROBE],
                document_prefix=document_prefix,
            )
        except EmbeddingError:
            raise
        if not probe_vectors or not probe_vectors[0]:
            raise IndexingServiceError(
                "invalid_embedding_response", "Ollama returned an invalid dimension probe."
            )
        return create_embedding_configuration(
            digest.model_name,
            digest.digest,
            len(probe_vectors[0]),
            prefix_strategy=strategy,
        )

    async def _execute_run(self, run_id: str) -> None:
        config: EmbeddingConfiguration | None = None
        try:
            async with self._semaphore:
                items = await asyncio.to_thread(run_item_ids, self.engine, run_id)
                if not items:
                    await asyncio.to_thread(finish_run, self.engine, run_id)
                    return
                config, _ = await self._configuration_for_run(run_id)
                for item_id in items:
                    header = await asyncio.to_thread(start_index_item, self.engine, item_id, config)
                    if header is None:
                        continue
                    try:
                        await self._index_document(item_id, run_id, config, header)
                    except (EmbeddingError, QdrantIndexError, IndexingServiceError) as exc:
                        if exc.code == "embedding_configuration_changed":
                            break
                        await asyncio.to_thread(
                            record_item_failure,
                            self.engine,
                            item_id,
                            config,
                            exc.code,
                            exc.message,
                            failed_chunks=0,
                        )
                await asyncio.to_thread(finish_run, self.engine, run_id)
        except (EmbeddingError, QdrantIndexError, IndexingServiceError) as exc:
            if config is None:
                snapshot = await asyncio.to_thread(active_configuration, self.engine)
                if snapshot and snapshot.vector_dimension:
                    try:
                        config = _as_embedding_configuration(snapshot)
                    except IndexingServiceError:
                        config = None
            await self._fail_run(run_id, config, exc.code, exc.message)
        except Exception:
            logger.exception(
                "Unexpected indexing run failure",
                extra={"run_id": run_id, "error_code": "embedding_request_failed"},
            )
            await self._fail_run(
                run_id,
                config,
                "embedding_request_failed",
                "Indexing could not be completed.",
            )

    async def _fail_run(
        self, run_id: str, config: EmbeddingConfiguration | None, code: str, message: str
    ) -> None:
        item_ids = await asyncio.to_thread(run_item_ids, self.engine, run_id)
        if config:
            for item_id in item_ids:
                await asyncio.to_thread(
                    record_item_failure,
                    self.engine,
                    item_id,
                    config,
                    code,
                    message,
                    failed_chunks=0,
                )
        await asyncio.to_thread(mark_indexing_run_failed, self.engine, run_id, code, message)

    async def _index_document(
        self,
        item_id: str,
        run_id: str,
        config: EmbeddingConfiguration,
        header: IndexingDocumentHeader,
    ) -> None:
        batch_size = self.settings.embedding_batch_size
        offset = 0
        processed = 0
        state_hash = hashlib.sha256()

        async def verify_active_digest() -> None:
            model_now = await self.embedding.get_model_digest(force_refresh=True)
            if (
                model_now.model_name.lower() == config.model_name
                and model_now.digest == config.model_digest
            ):
                return
            replacement = await self._discover_configuration(model_now)
            await asyncio.to_thread(
                record_configuration_change,
                self.engine,
                replacement,
                run_id,
            )
            raise IndexingServiceError(
                "embedding_configuration_changed",
                "The installed embedding model changed during indexing. "
                "No more points were written.",
                409,
            )

        while offset < header.chunk_count:
            chunks = await asyncio.to_thread(
                load_chunk_page,
                self.engine,
                header.id,
                offset=offset,
                limit=batch_size,
            )
            if not chunks:
                break
            for chunk in chunks:
                _update_chunk_fingerprint(
                    state_hash, chunk.id, chunk.chunk_index, chunk.content_hash
                )
            generated_count, reused_count = await index_document_chunk_batch(
                self.embedding,
                self.qdrant,
                config,
                header,
                chunks,
                verify_digest=verify_active_digest,
            )
            await asyncio.to_thread(
                record_chunk_progress,
                self.engine,
                run_id,
                generated=generated_count,
                reused=reused_count,
                indexed=len(chunks),
            )
            processed += len(chunks)
            offset += len(chunks)

        after = await asyncio.to_thread(read_document_header, self.engine, header.id)
        current_fingerprint = await self._document_chunk_fingerprint(header.id, batch_size)
        if (
            after is None
            or after.status != "ready"
            or after.version != header.version
            or after.content_hash != header.content_hash
            or current_fingerprint != state_hash.hexdigest()
            or processed != header.chunk_count
        ):
            await asyncio.to_thread(mark_item_outdated, self.engine, item_id, config)
            return

        await self.qdrant.delete_older_document_versions(config, header.id, header.version)
        indexed_at = datetime.now(UTC)
        marked = await asyncio.to_thread(
            mark_item_indexed,
            self.engine,
            item_id,
            config,
            header.version,
            header.content_hash,
            indexed_at,
        )
        if not marked:
            logger.info(
                "Document changed before indexing state was committed",
                extra={"document_id": header.id, "error_code": "interrupted"},
            )

    async def _document_chunk_fingerprint(self, document_id: str, page_size: int) -> str:
        fingerprint = hashlib.sha256()
        offset = 0
        while True:
            chunks = await asyncio.to_thread(
                load_chunk_page,
                self.engine,
                document_id,
                offset=offset,
                limit=page_size,
            )
            if not chunks:
                break
            for chunk in chunks:
                _update_chunk_fingerprint(
                    fingerprint, chunk.id, chunk.chunk_index, chunk.content_hash
                )
            offset += len(chunks)
            if len(chunks) < page_size:
                break
        return fingerprint.hexdigest()

    async def _cleanup_loop(self) -> None:
        while not self._shutdown_event.is_set():
            await self.process_cleanup_once()
            try:
                await asyncio.wait_for(
                    self._shutdown_event.wait(),
                    timeout=self.settings.indexing_cleanup_interval_seconds,
                )
            except TimeoutError:
                continue

    async def process_cleanup_once(self) -> None:
        work_items = await asyncio.to_thread(due_cleanup_work, self.engine)
        if not work_items:
            return
        configs = await asyncio.to_thread(registered_configurations, self.engine)
        collections = [
            config
            for config in configs
            if config.lifecycle_state != CollectionLifecycle.RETIRED.value
        ]
        claim_lease_seconds = max(30, math.ceil(self.settings.qdrant_timeout_seconds * 2 + 30))
        for work in work_items:
            try:
                claim = await asyncio.to_thread(
                    acquire_vector_work_claim,
                    self.engine,
                    work.document_id,
                    VectorWorkOwnerKind.OUTBOX,
                    work.id,
                    lease_seconds=claim_lease_seconds,
                )
            except VectorWorkClaimUncertain:
                await asyncio.to_thread(
                    fail_cleanup,
                    self.engine,
                    work.id,
                    "vector_work_claim_uncertain",
                    "Vector cleanup is blocked by an uncertain document operation.",
                )
                continue
            if claim is None:
                await asyncio.to_thread(
                    fail_cleanup,
                    self.engine,
                    work.id,
                    "vector_work_claim_busy",
                    "Vector cleanup is deferred while another document operation is active.",
                )
                continue
            try:
                await asyncio.to_thread(
                    mark_vector_work_in_flight,
                    self.engine,
                    work.document_id,
                    VectorWorkOwnerKind.OUTBOX,
                    work.id,
                    claim.fencing_token,
                    VectorWorkOperationKind.DELETE,
                )
            except Exception:
                await asyncio.to_thread(
                    release_vector_work_claim,
                    self.engine,
                    work.document_id,
                    VectorWorkOwnerKind.OUTBOX,
                    work.id,
                    claim.fencing_token,
                )
                raise

            try:
                for config in collections:
                    await asyncio.to_thread(
                        renew_vector_work_claim,
                        self.engine,
                        work.document_id,
                        VectorWorkOwnerKind.OUTBOX,
                        work.id,
                        claim.fencing_token,
                        lease_seconds=claim_lease_seconds,
                    )
                    await self.qdrant.delete_document_points(
                        config.collection_name, work.document_id
                    )
            except QdrantIndexError as exc:
                if exc.outcome_uncertain:
                    try:
                        await asyncio.to_thread(
                            mark_vector_work_uncertain,
                            self.engine,
                            work.document_id,
                            VectorWorkOwnerKind.OUTBOX,
                            work.id,
                            claim.fencing_token,
                        )
                    except VectorWorkClaimLost:
                        logger.warning(
                            "Vector cleanup claim was lost after an uncertain Qdrant response",
                            extra={"error_code": "vector_work_claim_lost"},
                        )
                else:
                    await asyncio.to_thread(
                        complete_vector_work_claim,
                        self.engine,
                        work.document_id,
                        VectorWorkOwnerKind.OUTBOX,
                        work.id,
                        claim.fencing_token,
                    )
                    await asyncio.to_thread(
                        release_vector_work_claim,
                        self.engine,
                        work.document_id,
                        VectorWorkOwnerKind.OUTBOX,
                        work.id,
                        claim.fencing_token,
                    )
                await asyncio.to_thread(fail_cleanup, self.engine, work.id, exc.code, exc.message)
                continue

            try:
                await asyncio.to_thread(
                    complete_vector_work_claim,
                    self.engine,
                    work.document_id,
                    VectorWorkOwnerKind.OUTBOX,
                    work.id,
                    claim.fencing_token,
                )
                await asyncio.to_thread(
                    complete_cleanup,
                    self.engine,
                    work.id,
                    expected_owner_id=work.id,
                    expected_fencing_token=claim.fencing_token,
                )
            finally:
                await asyncio.to_thread(
                    release_vector_work_claim,
                    self.engine,
                    work.document_id,
                    VectorWorkOwnerKind.OUTBOX,
                    work.id,
                    claim.fencing_token,
                )

    async def status(self) -> dict[str, object]:
        now = asyncio.get_running_loop().time()
        if (
            self._status_cache
            and now - self._status_cache[0] < self.settings.indexing_status_cache_seconds
        ):
            return dict(self._status_cache[1])
        config = await asyncio.to_thread(active_configuration, self.engine)
        try:
            digest = await self.embedding.get_model_digest()
            ollama_available = True
            model_name: str | None = digest.model_name
            model_digest: str | None = digest.digest
            config_changed = bool(
                config
                and (
                    config.model_name != digest.model_name.lower()
                    or config.model_digest != digest.digest
                )
            )
            model_error = None
        except EmbeddingError as exc:
            ollama_available = False
            model_name = self.settings.ollama_embedding_model
            model_digest = None
            config_changed = False
            model_error = {"code": exc.code, "message": exc.message}
        qdrant_available = await self.qdrant.health()
        counts = await asyncio.to_thread(
            global_indexing_counts,
            self.engine,
            config.configuration_id if config else None,
        )
        cleanup = await asyncio.to_thread(cleanup_counts)
        run = await asyncio.to_thread(last_indexing_error, self.engine)
        result: dict[str, object] = {
            **counts,
            **cleanup,
            "embedding_model": model_name,
            "embedding_digest": model_digest or (config.model_digest if config else None),
            "embedding_dimension": config.vector_dimension if config else None,
            "active_collection": config.collection_name if config else None,
            "active_configuration_id": config.configuration_id if config else None,
            "embedding_configuration_changed": config_changed,
            "ollama_available": ollama_available,
            "qdrant_available": qdrant_available,
            "last_error": run,
            "service_error": model_error,
        }
        self._status_cache = (now, result)
        return dict(result)

    async def get_run(self, run_id: str) -> dict[str, object] | None:
        return await asyncio.to_thread(get_indexing_run, self.engine, run_id)

    async def reconcile(self, *, dry_run: bool = True) -> dict[str, object]:
        active = await asyncio.to_thread(active_configuration, self.engine)
        run_id = await asyncio.to_thread(
            create_reconcile_run,
            self.engine,
            active.configuration_id if active else None,
        )
        report: dict[str, object] = {
            "run_id": run_id,
            "dry_run": dry_run,
            "collections_checked": 0,
            "points_checked": 0,
            "orphaned_points": 0,
            "stale_version_points": 0,
            "missing_vectors": 0,
            "registry_inconsistencies": [],
            "repaired_points": 0,
            "requeued_documents": 0,
        }
        try:
            all_configurations = await asyncio.to_thread(registered_configurations, self.engine)
            configurations = all_configurations
            qdrant_collections = await self.qdrant.collection_names()
            registered_names = {item.collection_name for item in all_configurations}
            inconsistencies: list[str] = []
            report["registry_inconsistencies"] = inconsistencies
            inconsistencies.extend(
                f"unregistered:{name}"
                for name in sorted(qdrant_collections - registered_names)
                if name.startswith("astra_knowledge_")
            )
            active_config = (
                _as_embedding_configuration(active) if active and active.vector_dimension else None
            )
            for snapshot in configurations:
                report["collections_checked"] += 1
                if snapshot.collection_name not in qdrant_collections:
                    inconsistencies.append(f"missing:{snapshot.collection_name}")
                    if active and snapshot.configuration_id == active.configuration_id:
                        await self._reconcile_missing_vectors(
                            report,
                            active.configuration_id,
                            snapshot.collection_name,
                            run_id,
                            dry_run,
                            collection_available=False,
                        )
                    continue
                try:
                    config = _as_embedding_configuration(snapshot)
                    await self.qdrant.validate_active_collection(config)
                except IndexingServiceError:
                    config = None
                    inconsistencies.append(f"incompatible:{snapshot.collection_name}")
                except QdrantIndexError as exc:
                    if exc.code == "qdrant_unavailable":
                        raise
                    config = None
                    inconsistencies.append(f"incompatible:{snapshot.collection_name}")

                offset = None
                while True:
                    points, next_offset = await self.qdrant.scroll_points(
                        snapshot.collection_name, offset=offset, limit=128
                    )
                    report["points_checked"] += len(points)
                    document_ids = [
                        point.payload.get("document_id")
                        for point in points
                        if point.payload and isinstance(point.payload.get("document_id"), str)
                    ]
                    document_rows = await asyncio.to_thread(
                        lookup_document_versions, self.engine, list(set(document_ids))
                    )
                    delete_ids: list[str] = []
                    for point in points:
                        payload = point.payload or {}
                        document_id = payload.get("document_id")
                        config_id = payload.get("embedding_configuration_id")
                        if config_id != snapshot.configuration_id:
                            inconsistency = f"point_configuration:{snapshot.collection_name}"
                            if inconsistency not in inconsistencies:
                                inconsistencies.append(inconsistency)
                        document = document_rows.get(document_id)
                        is_orphan = (
                            not isinstance(document_id, str)
                            or document is None
                            or document[0] != "ready"
                        )
                        is_stale = not is_orphan and payload.get("document_version") != document[1]
                        if is_orphan:
                            report["orphaned_points"] += 1
                            if not dry_run:
                                delete_ids.append(str(point.id))
                        elif is_stale:
                            report["stale_version_points"] += 1
                            if not dry_run:
                                delete_ids.append(str(point.id))
                    if delete_ids:
                        await self.qdrant.delete_points_by_ids(snapshot.collection_name, delete_ids)
                        report["repaired_points"] += len(delete_ids)
                    if not next_offset:
                        break
                    offset = next_offset
                if active and snapshot.configuration_id == active.configuration_id:
                    if active_config is None:
                        raise IndexingServiceError(
                            "qdrant_collection_incompatible",
                            "The active embedding configuration is incomplete.",
                        )
                    await self._reconcile_missing_vectors(
                        report,
                        active.configuration_id,
                        snapshot.collection_name,
                        run_id,
                        dry_run,
                        collection_available=True,
                    )
            await asyncio.to_thread(finish_reconcile_run, self.engine, run_id)
        except (QdrantIndexError, IndexingServiceError) as exc:
            await asyncio.to_thread(
                finish_reconcile_run,
                self.engine,
                run_id,
                failed=True,
                code=exc.code,
                message=exc.message,
            )
            raise IndexingServiceError(exc.code, exc.message, 503) from None
        return report

    async def _reconcile_missing_vectors(
        self,
        report: dict[str, object],
        configuration_id: str,
        collection_name: str,
        run_id: str,
        dry_run: bool,
        *,
        collection_available: bool,
    ) -> None:
        after_id: str | None = None
        page_size = 100
        while True:
            documents = await asyncio.to_thread(
                reconciliation_documents,
                self.engine,
                configuration_id,
                after_id=after_id,
                limit=page_size,
            )
            if not documents:
                break
            for item in documents:
                after_id = item.header.id
                missing = 0
                offset = 0
                while offset < item.header.chunk_count:
                    chunks = await asyncio.to_thread(
                        load_chunk_page,
                        self.engine,
                        item.header.id,
                        offset=offset,
                        limit=self.settings.embedding_batch_size * 8,
                    )
                    if not chunks:
                        break
                    point_ids = [point_id_for_chunk(chunk.id) for chunk in chunks]
                    found = (
                        await self.qdrant.retrieve_points(collection_name, point_ids)
                        if collection_available
                        else []
                    )
                    stored = {str(point.id): point for point in found}
                    for chunk, point_id in zip(chunks, point_ids, strict=True):
                        point = stored.get(point_id)
                        payload = point.payload if point else None
                        if (
                            not payload
                            or payload.get("document_id") != item.header.id
                            or payload.get("chunk_id") != chunk.id
                            or payload.get("document_version") != item.header.version
                            or payload.get("content_hash") != chunk.content_hash
                            or payload.get("embedding_configuration_id") != configuration_id
                        ):
                            missing += 1
                    offset += len(chunks)
                if missing:
                    report["missing_vectors"] += missing
                    if not dry_run and await asyncio.to_thread(
                        mark_reconcile_missing_vectors,
                        self.engine,
                        item.header.id,
                        configuration_id,
                        run_id,
                    ):
                        report["requeued_documents"] += 1
            if len(documents) < page_size:
                break


def _update_chunk_fingerprint(
    fingerprint: Any, chunk_id: str, chunk_index: int, content_hash: str
) -> None:
    fingerprint.update(f"{chunk_index}:{chunk_id}:{content_hash}\n".encode())


def mark_indexing_run_failed(engine: Engine, run_id: str, code: str, message: str) -> None:
    from app.services.indexing_persistence import mark_global_run_failed

    mark_global_run_failed(engine, run_id, code, message)


def last_indexing_error(engine: Engine) -> dict[str, str] | None:
    from sqlalchemy import select
    from sqlalchemy.orm import Session

    from app.db.models import IndexingRun

    with Session(engine) as session:
        run = session.scalar(
            select(IndexingRun)
            .where(IndexingRun.error_code.is_not(None))
            .order_by(IndexingRun.created_at.desc())
            .limit(1)
        )
        if run is None:
            return None
        return {
            "code": run.error_code or "embedding_request_failed",
            "message": run.error_message or "Indexing could not be completed.",
        }
