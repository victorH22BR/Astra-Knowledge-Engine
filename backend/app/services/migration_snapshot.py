from __future__ import annotations

import asyncio
import hashlib
import math
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

from sqlalchemy import func, select

from app.core.config import Settings
from app.db.database import Engine
from app.db.models import (
    Document,
    DocumentChangeEvent,
    DocumentStatus,
    EmbeddingMigrationItemStatus,
    EmbeddingMigrationState,
    VectorWorkOperationKind,
    VectorWorkOwnerKind,
    utc_now,
)
from app.services.embedding import (
    DIMENSION_PROBE,
    EmbeddingConfiguration,
    EmbeddingError,
    OllamaEmbeddingClient,
    create_embedding_configuration,
    prefix_strategy_for_model,
)
from app.services.indexing import (
    IndexingServiceError,
    _as_embedding_configuration,
    _update_chunk_fingerprint,
    index_document_chunk_batch,
)
from app.services.indexing_persistence import (
    active_configuration,
    configuration_by_id,
    configuration_for_digest,
    load_chunk_page,
    read_document_header,
    register_building_configuration,
    set_configuration_lifecycle,
)
from app.services.migration_persistence import (
    EmbeddingMigrationItemSnapshot,
    EmbeddingMigrationSnapshot,
    InvalidMigrationTargetIdentity,
    MigrationItemInput,
    MigrationItemNotFound,
    MigrationLeaseLost,
    MigrationSnapshotNotComplete,
    VectorWorkClaimLost,
    VectorWorkClaimUncertain,
    VectorWorkDocumentChanged,
    acquire_embedding_migration_lease,
    acquire_vector_work_claim,
    begin_embedding_migration_catch_up,
    capture_embedding_migration_catch_up_high_water,
    checkpoint_embedding_migration_catch_up_high_water,
    claim_embedding_migration_catch_up_item,
    claim_embedding_migration_item,
    complete_embedding_migration_catch_up_item,
    complete_embedding_migration_snapshot_item,
    complete_vector_work_claim,
    create_catch_up_event_items,
    create_embedding_migration_items,
    document_change_event_high_water,
    get_embedding_migration,
    get_embedding_migration_item,
    list_document_change_events,
    list_snapshot_migration_work_items,
    mark_vector_work_in_flight,
    mark_vector_work_uncertain,
    persist_embedding_migration_progress,
    release_embedding_migration_lease,
    release_vector_work_claim,
    renew_embedding_migration_lease,
    resolve_embedding_migration_target,
    snapshot_document_is_current,
    update_embedding_migration_item,
)
from app.services.qdrant_index import QdrantIndexError, QdrantIndexService


class _SnapshotDocumentChanged(Exception):
    pass


class _VectorWorkClaimBusy(Exception):
    pass


class MigrationSnapshotWorker:
    def __init__(
        self,
        engine: Engine,
        settings: Settings,
        *,
        embedding_client: OllamaEmbeddingClient | None = None,
        qdrant_service: QdrantIndexService | None = None,
        inference_semaphore: asyncio.Semaphore | None = None,
        snapshot_page_size: int = 100,
    ) -> None:
        if not 1 <= snapshot_page_size <= 1000:
            raise ValueError("Snapshot page size must be between 1 and 1000")
        self.engine = engine
        self.settings = settings
        self.embedding = embedding_client or OllamaEmbeddingClient(settings)
        self.qdrant = qdrant_service or QdrantIndexService(settings)
        self.inference_semaphore = inference_semaphore or asyncio.Semaphore(
            settings.indexing_concurrency
        )
        self.snapshot_page_size = snapshot_page_size
        self.chunk_batch_size = min(settings.embedding_batch_size, 4)
        self.claim_lease_seconds = max(30, math.ceil(settings.qdrant_timeout_seconds * 2 + 30))
        self._worker_semaphore = asyncio.Semaphore(1)

    async def run_snapshot(
        self,
        migration_id: str,
        owner_id: str,
        *,
        lease_seconds: int = 300,
    ) -> EmbeddingMigrationSnapshot:
        async with self._worker_semaphore:
            lease = await asyncio.to_thread(
                acquire_embedding_migration_lease,
                self.engine,
                migration_id,
                owner_id,
                lease_seconds=lease_seconds,
            )
            if lease is None:
                raise MigrationLeaseLost(migration_id)
            fencing_token = lease.fencing_token
            try:
                migration = await asyncio.to_thread(
                    get_embedding_migration, self.engine, migration_id
                )
                if migration is None:
                    raise MigrationItemNotFound(migration_id)
                if migration.state == EmbeddingMigrationState.QUEUED.value:
                    migration = await asyncio.to_thread(
                        persist_embedding_migration_progress,
                        self.engine,
                        migration_id,
                        expected_lease_owner=owner_id,
                        expected_fencing_token=fencing_token,
                        state=EmbeddingMigrationState.PREPARING.value,
                    )
                if migration.state == EmbeddingMigrationState.FAILED.value:
                    raise IndexingServiceError(
                        migration.last_error_code or "migration_failed",
                        migration.last_error_message or "The migration has failed.",
                        409,
                    )
                target = await self._prepare_target(migration_id, owner_id, fencing_token)
                migration = await asyncio.to_thread(
                    get_embedding_migration, self.engine, migration_id
                )
                if migration is None:
                    raise MigrationItemNotFound(migration_id)
                if migration.state in {
                    EmbeddingMigrationState.PREPARING.value,
                    EmbeddingMigrationState.SNAPSHOTTING.value,
                }:
                    migration = await asyncio.to_thread(
                        self._capture_snapshot_sync,
                        migration_id,
                        owner_id,
                        fencing_token,
                        self.snapshot_page_size,
                        lease_seconds,
                    )
                if migration.state == EmbeddingMigrationState.SNAPSHOT_INDEXING.value:
                    await self._process_snapshot_items(
                        migration,
                        target,
                        owner_id,
                        fencing_token,
                        lease_seconds,
                    )
                result = await asyncio.to_thread(get_embedding_migration, self.engine, migration_id)
                if result is None:
                    raise MigrationItemNotFound(migration_id)
                return result
            finally:
                owns_lease = await asyncio.to_thread(
                    self._owns_migration_lease,
                    migration_id,
                    owner_id,
                    fencing_token,
                )
                if owns_lease:
                    await asyncio.to_thread(
                        release_embedding_migration_lease,
                        self.engine,
                        migration_id,
                        owner_id,
                        fencing_token,
                    )

    async def run_catch_up(
        self,
        migration_id: str,
        owner_id: str,
        *,
        lease_seconds: int = 300,
    ) -> EmbeddingMigrationSnapshot:
        async with self._worker_semaphore:
            lease = await asyncio.to_thread(
                acquire_embedding_migration_lease,
                self.engine,
                migration_id,
                owner_id,
                lease_seconds=lease_seconds,
            )
            if lease is None:
                raise MigrationLeaseLost(migration_id)
            fencing_token = lease.fencing_token
            try:
                migration = await asyncio.to_thread(
                    get_embedding_migration, self.engine, migration_id
                )
                if migration is None:
                    raise MigrationItemNotFound(migration_id)
                if migration.state == EmbeddingMigrationState.SNAPSHOT_INDEXING.value:
                    try:
                        migration = await asyncio.to_thread(
                            begin_embedding_migration_catch_up,
                            self.engine,
                            migration_id,
                            expected_lease_owner=owner_id,
                            expected_fencing_token=fencing_token,
                        )
                    except MigrationSnapshotNotComplete:
                        raise IndexingServiceError(
                            "migration_snapshot_incomplete",
                            "Snapshot items must be terminal before catch-up can begin.",
                            409,
                        ) from None
                elif migration.state != EmbeddingMigrationState.CATCHING_UP.value:
                    raise IndexingServiceError(
                        "migration_state_invalid",
                        "Catch-up is only valid after a complete snapshot.",
                        409,
                    )

                target = await self._prepare_target(migration_id, owner_id, fencing_token)
                await self._process_catch_up_events(
                    migration,
                    target,
                    owner_id,
                    fencing_token,
                    lease_seconds,
                )
                result = await asyncio.to_thread(get_embedding_migration, self.engine, migration_id)
                if result is None:
                    raise MigrationItemNotFound(migration_id)
                return result
            finally:
                owns_lease = await asyncio.to_thread(
                    self._owns_migration_lease,
                    migration_id,
                    owner_id,
                    fencing_token,
                )
                if owns_lease:
                    await asyncio.to_thread(
                        release_embedding_migration_lease,
                        self.engine,
                        migration_id,
                        owner_id,
                        fencing_token,
                    )

    def _owns_migration_lease(self, migration_id: str, owner_id: str, fencing_token: int) -> bool:
        migration = get_embedding_migration(self.engine, migration_id)
        return bool(
            migration
            and migration.lease_owner == owner_id
            and migration.fencing_token == fencing_token
            and migration.lease_expires_at is not None
            and migration.lease_expires_at > utc_now()
        )

    async def _prepare_target(
        self,
        migration_id: str,
        owner_id: str,
        fencing_token: int,
    ) -> EmbeddingConfiguration:
        migration = await asyncio.to_thread(get_embedding_migration, self.engine, migration_id)
        if migration is None:
            raise MigrationItemNotFound(migration_id)
        if migration.state not in {
            EmbeddingMigrationState.PREPARING.value,
            EmbeddingMigrationState.SNAPSHOTTING.value,
            EmbeddingMigrationState.SNAPSHOT_INDEXING.value,
            EmbeddingMigrationState.CATCHING_UP.value,
        }:
            raise IndexingServiceError(
                "migration_state_invalid",
                "The migration is not ready to prepare its snapshot target.",
                409,
            )
        target_id: str | None = migration.target_configuration_id
        try:
            source = await asyncio.to_thread(active_configuration, self.engine)
            if source is None or source.configuration_id != migration.source_configuration_id:
                raise IndexingServiceError(
                    "migration_source_changed",
                    "The active configuration no longer matches the migration source.",
                    409,
                )
            digest = await self.embedding.get_model_digest(
                force_refresh=True,
                model_name=migration.requested_target_model_name,
            )
            if digest.model_name.strip().lower() != migration.requested_target_model_name:
                raise IndexingServiceError(
                    "migration_target_changed",
                    "The installed model does not match the requested migration target.",
                    409,
                )

            if migration.target_configuration_id is not None:
                target_row = await asyncio.to_thread(
                    configuration_by_id, self.engine, migration.target_configuration_id
                )
                if target_row is None:
                    raise InvalidMigrationTargetIdentity(
                        "The frozen target configuration is no longer registered"
                    )
                target = _as_embedding_configuration(target_row)
                if (
                    target.configuration_json != migration.frozen_target_configuration_json
                    or target.model_name != digest.model_name.strip().lower()
                    or target.model_digest != digest.digest
                ):
                    raise IndexingServiceError(
                        "migration_target_changed",
                        "The installed target model no longer matches the frozen identity.",
                        409,
                    )
            else:
                registered = await asyncio.to_thread(
                    configuration_for_digest,
                    self.engine,
                    digest.model_name,
                    digest.digest,
                )
                if registered is not None:
                    target = _as_embedding_configuration(registered)
                else:
                    strategy, document_prefix, _ = prefix_strategy_for_model(digest.model_name)
                    async with self.inference_semaphore:
                        vectors = await self.embedding.embed(
                            [DIMENSION_PROBE],
                            document_prefix=document_prefix,
                            model_name=digest.model_name,
                        )
                    if not vectors or not vectors[0]:
                        raise EmbeddingError(
                            "invalid_embedding_response",
                            "Ollama returned an invalid dimension probe.",
                        )
                    after_probe = await self.embedding.get_model_digest(
                        force_refresh=True,
                        model_name=digest.model_name,
                    )
                    if after_probe.digest != digest.digest:
                        raise IndexingServiceError(
                            "migration_target_changed",
                            "The target model digest changed during dimension discovery.",
                            409,
                        )
                    target = create_embedding_configuration(
                        digest.model_name,
                        digest.digest,
                        len(vectors[0]),
                        prefix_strategy=strategy,
                    )

                if target.model_name != migration.requested_target_model_name:
                    raise InvalidMigrationTargetIdentity(
                        "Resolved model does not match the requested target model"
                    )
                if (
                    target.configuration_id == migration.source_configuration_id
                    or target.collection_name == source.collection_name
                ):
                    raise IndexingServiceError(
                        "migration_target_same_as_active",
                        "The target configuration is identical to the active configuration.",
                        409,
                    )
                target_id = target.configuration_id
                await asyncio.to_thread(register_building_configuration, self.engine, target)
                await asyncio.to_thread(
                    resolve_embedding_migration_target,
                    self.engine,
                    migration_id,
                    target.configuration_id,
                    target.configuration_json,
                    expected_lease_owner=owner_id,
                    expected_fencing_token=fencing_token,
                )
                target_id = target.configuration_id

            if (
                target.configuration_id == migration.source_configuration_id
                or target.collection_name == source.collection_name
            ):
                raise IndexingServiceError(
                    "migration_target_same_as_active",
                    "The target collection must differ from the active collection.",
                    409,
                )
            await asyncio.to_thread(register_building_configuration, self.engine, target)
            await self._renew_lease(migration_id, owner_id, fencing_token, 300)
            await self.qdrant.ensure_bootstrap_collection(target)
            return target
        except (
            EmbeddingError,
            IndexingServiceError,
            QdrantIndexError,
            InvalidMigrationTargetIdentity,
        ) as exc:
            current = await asyncio.to_thread(get_embedding_migration, self.engine, migration_id)
            if current is not None and current.lease_owner == owner_id:
                code = getattr(exc, "code", "migration_target_invalid")
                message = getattr(exc, "message", str(exc))
                await asyncio.to_thread(
                    persist_embedding_migration_progress,
                    self.engine,
                    migration_id,
                    expected_lease_owner=owner_id,
                    expected_fencing_token=fencing_token,
                    state=EmbeddingMigrationState.FAILED.value,
                    last_error_code=code,
                    last_error_message=message,
                )
                if target_id is not None:
                    await asyncio.to_thread(
                        set_configuration_lifecycle,
                        self.engine,
                        target_id,
                        "failed",
                        error_code=code,
                    )
            raise

    def _capture_snapshot_sync(
        self,
        migration_id: str,
        owner_id: str,
        fencing_token: int,
        page_size: int,
        lease_seconds: int,
    ) -> EmbeddingMigrationSnapshot:
        if not 1 <= page_size <= 1000:
            raise ValueError("Snapshot page size must be between 1 and 1000")
        migration = get_embedding_migration(self.engine, migration_id)
        if migration is None:
            raise MigrationItemNotFound(migration_id)
        if migration.snapshot_complete:
            if migration.state == EmbeddingMigrationState.SNAPSHOT_INDEXING.value:
                return migration
            return persist_embedding_migration_progress(
                self.engine,
                migration_id,
                expected_lease_owner=owner_id,
                expected_fencing_token=fencing_token,
                state=EmbeddingMigrationState.SNAPSHOT_INDEXING.value,
            )
        if migration.state not in {
            EmbeddingMigrationState.PREPARING.value,
            EmbeddingMigrationState.SNAPSHOTTING.value,
        }:
            raise IndexingServiceError(
                "migration_state_invalid",
                "Snapshot capture is not valid in the current migration state.",
                409,
            )
        generation = migration.snapshot_generation + 1
        persist_embedding_migration_progress(
            self.engine,
            migration_id,
            expected_lease_owner=owner_id,
            expected_fencing_token=fencing_token,
            state=EmbeddingMigrationState.SNAPSHOTTING.value,
            snapshot_generation=generation,
            snapshot_high_water_sequence=None,
            snapshot_complete=False,
        )

        with self.engine.connect() as read_connection, read_connection.begin():
            # sqlite3's legacy transaction mode does not start a DB transaction for SELECTs.
            read_connection.exec_driver_sql("BEGIN")
            high_water = read_connection.execute(
                select(func.coalesce(func.max(DocumentChangeEvent.sequence), 0))
            ).scalar_one()
            high_water = int(high_water)
            persist_embedding_migration_progress(
                self.engine,
                migration_id,
                expected_lease_owner=owner_id,
                expected_fencing_token=fencing_token,
                snapshot_high_water_sequence=high_water,
            )
            last_id: str | None = None
            while True:
                query = select(Document.id, Document.version, Document.content_hash).where(
                    Document.status == DocumentStatus.READY.value
                )
                if last_id is not None:
                    query = query.where(Document.id > last_id)
                query = query.order_by(Document.id).limit(page_size)
                rows = read_connection.execute(query).all()
                if not rows:
                    break
                items = [
                    MigrationItemInput(
                        document_id_snapshot=row.id,
                        phase="snapshot",
                        document_version=row.version,
                        content_hash=row.content_hash,
                        snapshot_generation=generation,
                    )
                    for row in rows
                ]
                create_embedding_migration_items(
                    self.engine,
                    migration_id,
                    items,
                    expected_lease_owner=owner_id,
                    expected_fencing_token=fencing_token,
                )
                last_id = rows[-1].id
                renew_embedding_migration_lease(
                    self.engine,
                    migration_id,
                    owner_id,
                    fencing_token,
                    lease_seconds=lease_seconds,
                )

            renew_embedding_migration_lease(
                self.engine,
                migration_id,
                owner_id,
                fencing_token,
                lease_seconds=lease_seconds,
            )
            return persist_embedding_migration_progress(
                self.engine,
                migration_id,
                expected_lease_owner=owner_id,
                expected_fencing_token=fencing_token,
                state=EmbeddingMigrationState.SNAPSHOT_INDEXING.value,
                snapshot_complete=True,
            )

    async def _process_snapshot_items(
        self,
        migration: EmbeddingMigrationSnapshot,
        config: EmbeddingConfiguration,
        owner_id: str,
        fencing_token: int,
        lease_seconds: int,
    ) -> None:
        if (
            not migration.snapshot_complete
            or migration.snapshot_high_water_sequence is None
            or migration.target_configuration_id != config.configuration_id
        ):
            raise IndexingServiceError(
                "migration_snapshot_invalid",
                "The durable snapshot is incomplete or its target identity changed.",
                409,
            )
        after_id: str | None = None
        while True:
            items = await asyncio.to_thread(
                list_snapshot_migration_work_items,
                self.engine,
                migration.id,
                migration.snapshot_generation,
                after_id=after_id,
                limit=self.snapshot_page_size,
            )
            if not items:
                return
            after_id = items[-1].id
            for candidate in items:
                item = await asyncio.to_thread(
                    claim_embedding_migration_item,
                    self.engine,
                    candidate.id,
                    expected_snapshot_generation=migration.snapshot_generation,
                    expected_lease_owner=owner_id,
                    expected_fencing_token=fencing_token,
                )
                if item is None:
                    continue
                try:
                    await self._index_snapshot_item(
                        migration,
                        item,
                        config,
                        owner_id,
                        fencing_token,
                        lease_seconds,
                    )
                except _SnapshotDocumentChanged:
                    await self._set_item_status(
                        item.id,
                        EmbeddingMigrationItemStatus.SUPERSEDED.value,
                        owner_id,
                        fencing_token,
                    )
                except (
                    EmbeddingError,
                    IndexingServiceError,
                    QdrantIndexError,
                    _VectorWorkClaimBusy,
                    VectorWorkClaimLost,
                    VectorWorkClaimUncertain,
                ) as exc:
                    code = getattr(exc, "code", "vector_work_claim_lost")
                    message = getattr(exc, "message", str(exc))
                    await self._set_item_failure(item.id, code, message, owner_id, fencing_token)
                    if code == "migration_target_changed":
                        await self._fail_migration(
                            migration.id,
                            config.configuration_id,
                            owner_id,
                            fencing_token,
                            code,
                            message,
                        )
                        return

    async def _index_snapshot_item(
        self,
        migration: EmbeddingMigrationSnapshot,
        item: EmbeddingMigrationItemSnapshot,
        config: EmbeddingConfiguration,
        owner_id: str,
        fencing_token: int,
        lease_seconds: int,
    ) -> None:
        document_version = item.document_version
        content_hash = item.content_hash
        if document_version is None or content_hash is None:
            raise IndexingServiceError(
                "migration_snapshot_invalid",
                "Snapshot item is missing its observed document identity.",
                409,
            )
        high_water = migration.snapshot_high_water_sequence
        if high_water is None or not await asyncio.to_thread(
            snapshot_document_is_current,
            self.engine,
            item.document_id_snapshot,
            document_version,
            content_hash,
            high_water,
        ):
            raise _SnapshotDocumentChanged

        header = await asyncio.to_thread(
            read_document_header, self.engine, item.document_id_snapshot
        )
        if header is None:
            raise _SnapshotDocumentChanged
        if (
            header.status != DocumentStatus.READY.value
            or header.version != document_version
            or header.content_hash != content_hash
        ):
            raise _SnapshotDocumentChanged

        async def verify_target_digest() -> None:
            await self._renew_lease(migration.id, owner_id, fencing_token, lease_seconds)
            digest = await self.embedding.get_model_digest(
                force_refresh=True,
                model_name=config.model_name,
            )
            if (
                digest.model_name.strip().lower() != config.model_name
                or digest.digest != config.model_digest
            ):
                raise IndexingServiceError(
                    "migration_target_changed",
                    "The installed target model no longer matches the frozen identity.",
                    409,
                )

        await verify_target_digest()
        fingerprint = hashlib.sha256()
        offset = 0
        processed = 0
        while offset < header.chunk_count:
            if not await asyncio.to_thread(
                snapshot_document_is_current,
                self.engine,
                item.document_id_snapshot,
                document_version,
                content_hash,
                high_water,
            ):
                raise _SnapshotDocumentChanged
            chunks = await asyncio.to_thread(
                load_chunk_page,
                self.engine,
                item.document_id_snapshot,
                offset=offset,
                limit=self.chunk_batch_size,
            )
            if not chunks:
                break
            for chunk in chunks:
                _update_chunk_fingerprint(
                    fingerprint, chunk.id, chunk.chunk_index, chunk.content_hash
                )

            claim: dict[str, int] = {}

            async def before_upsert(claim_state: dict[str, int] = claim) -> None:
                await self._renew_lease(migration.id, owner_id, fencing_token, lease_seconds)
                if not await asyncio.to_thread(
                    snapshot_document_is_current,
                    self.engine,
                    item.document_id_snapshot,
                    document_version,
                    content_hash,
                    high_water,
                ):
                    raise _SnapshotDocumentChanged
                try:
                    acquired = await asyncio.to_thread(
                        acquire_vector_work_claim,
                        self.engine,
                        item.document_id_snapshot,
                        VectorWorkOwnerKind.MIGRATION,
                        migration.id,
                        lease_seconds=self.claim_lease_seconds,
                        operation_kind=VectorWorkOperationKind.UPSERT,
                        expected_document_version=document_version,
                        expected_content_hash=content_hash,
                        through_sequence=high_water,
                    )
                except VectorWorkDocumentChanged:
                    raise _SnapshotDocumentChanged from None
                if acquired is None:
                    raise _VectorWorkClaimBusy
                claim_state["token"] = acquired.fencing_token

            async def after_upsert(
                write_completed: bool, claim_state: dict[str, int] = claim
            ) -> None:
                token = claim_state.pop("token", None)
                if token is None:
                    return
                if write_completed:
                    try:
                        await asyncio.to_thread(
                            complete_vector_work_claim,
                            self.engine,
                            item.document_id_snapshot,
                            VectorWorkOwnerKind.MIGRATION,
                            migration.id,
                            token,
                        )
                    except VectorWorkClaimLost:
                        await asyncio.to_thread(
                            mark_vector_work_uncertain,
                            self.engine,
                            item.document_id_snapshot,
                            VectorWorkOwnerKind.MIGRATION,
                            migration.id,
                            token,
                        )
                        raise
                    await asyncio.to_thread(
                        release_vector_work_claim,
                        self.engine,
                        item.document_id_snapshot,
                        VectorWorkOwnerKind.MIGRATION,
                        migration.id,
                        token,
                    )
                else:
                    await asyncio.to_thread(
                        mark_vector_work_uncertain,
                        self.engine,
                        item.document_id_snapshot,
                        VectorWorkOwnerKind.MIGRATION,
                        migration.id,
                        token,
                    )

            await index_document_chunk_batch(
                self.embedding,
                self.qdrant,
                config,
                header,
                chunks,
                model_name=config.model_name,
                verify_digest=verify_target_digest,
                verify_before_embed=True,
                before_upsert=before_upsert,
                after_upsert=after_upsert,
                inference_semaphore=self.inference_semaphore,
                retry_upsert_once=True,
            )
            processed += len(chunks)
            offset += len(chunks)

        current_fingerprint = await self._document_chunk_fingerprint(item.document_id_snapshot)
        if (
            processed != header.chunk_count
            or fingerprint.hexdigest() != current_fingerprint
            or not await asyncio.to_thread(
                snapshot_document_is_current,
                self.engine,
                item.document_id_snapshot,
                document_version,
                content_hash,
                high_water,
            )
        ):
            raise _SnapshotDocumentChanged

        await self._run_claimed_delete(
            migration,
            item,
            owner_id,
            fencing_token,
            lease_seconds,
            lambda: self.qdrant.delete_older_document_versions(
                config, item.document_id_snapshot, document_version
            ),
        )
        await asyncio.to_thread(
            complete_embedding_migration_snapshot_item,
            self.engine,
            item.id,
            config,
            expected_lease_owner=owner_id,
            expected_fencing_token=fencing_token,
            expected_document_version=document_version,
            expected_content_hash=content_hash,
        )

    async def _process_catch_up_events(
        self,
        migration: EmbeddingMigrationSnapshot,
        config: EmbeddingConfiguration,
        owner_id: str,
        fencing_token: int,
        lease_seconds: int,
    ) -> None:
        migration_id = migration.id
        while True:
            migration = await asyncio.to_thread(
                capture_embedding_migration_catch_up_high_water,
                self.engine,
                migration_id,
                expected_lease_owner=owner_id,
                expected_fencing_token=fencing_token,
            )
            through_sequence = migration.catch_up_high_water_sequence
            if through_sequence is None:
                raise IndexingServiceError(
                    "migration_snapshot_invalid",
                    "Catch-up has no durable high-water sequence.",
                    409,
                )
            cursor = migration.applied_sequence
            while cursor < through_sequence:
                events = await asyncio.to_thread(
                    list_document_change_events,
                    self.engine,
                    after_sequence=cursor,
                    through_sequence=through_sequence,
                    limit=self.snapshot_page_size,
                )
                if not events:
                    migration = await asyncio.to_thread(
                        checkpoint_embedding_migration_catch_up_high_water,
                        self.engine,
                        migration_id,
                        through_sequence,
                        expected_lease_owner=owner_id,
                        expected_fencing_token=fencing_token,
                    )
                    cursor = migration.applied_sequence
                    break

                items = await asyncio.to_thread(
                    create_catch_up_event_items,
                    self.engine,
                    migration_id,
                    events,
                    expected_lease_owner=owner_id,
                    expected_fencing_token=fencing_token,
                )
                for event, candidate in zip(events, items, strict=True):
                    migration = await asyncio.to_thread(
                        get_embedding_migration, self.engine, migration_id
                    )
                    if migration is None:
                        raise MigrationItemNotFound(migration_id)
                    if event.sequence <= migration.applied_sequence:
                        cursor = migration.applied_sequence
                        continue
                    item = await asyncio.to_thread(
                        claim_embedding_migration_catch_up_item,
                        self.engine,
                        candidate.id,
                        expected_lease_owner=owner_id,
                        expected_fencing_token=fencing_token,
                    )
                    if item is None:
                        existing = await asyncio.to_thread(
                            get_embedding_migration_item,
                            self.engine,
                            candidate.id,
                        )
                        if existing is None:
                            raise MigrationItemNotFound(candidate.id)
                        if existing.status in {
                            EmbeddingMigrationItemStatus.SUCCEEDED.value,
                            EmbeddingMigrationItemStatus.SUPERSEDED.value,
                        }:
                            raise IndexingServiceError(
                                "migration_event_checkpoint_inconsistent",
                                "A terminal event item is ahead of the durable cursor.",
                                409,
                            )
                        continue
                    try:
                        (
                            terminal_status,
                            reconciled_version,
                            reconciled_hash,
                        ) = await self._reconcile_catch_up_event(
                            migration,
                            item,
                            config,
                            owner_id,
                            fencing_token,
                            lease_seconds,
                            through_sequence,
                        )
                    except (_SnapshotDocumentChanged, VectorWorkDocumentChanged):
                        terminal_status = EmbeddingMigrationItemStatus.SUPERSEDED.value
                        reconciled_version = None
                        reconciled_hash = None
                    except (
                        EmbeddingError,
                        IndexingServiceError,
                        QdrantIndexError,
                        _VectorWorkClaimBusy,
                        VectorWorkClaimLost,
                        VectorWorkClaimUncertain,
                    ) as exc:
                        code = getattr(exc, "code", "migration_vector_operation_uncertain")
                        message = getattr(exc, "message", str(exc))
                        if isinstance(exc, _VectorWorkClaimBusy):
                            code = "migration_vector_work_busy"
                            message = (
                                "Catch-up is deferred while another vector operation is active."
                            )
                        elif isinstance(exc, VectorWorkClaimUncertain):
                            code = "migration_vector_operation_uncertain"
                            message = "Catch-up is blocked by an uncertain vector operation."
                        await self._set_item_failure(
                            item.id,
                            code,
                            message,
                            owner_id,
                            fencing_token,
                        )
                        if code == "migration_target_changed":
                            await self._fail_migration(
                                migration_id,
                                config.configuration_id,
                                owner_id,
                                fencing_token,
                                code,
                                message,
                            )
                        else:
                            await asyncio.to_thread(
                                persist_embedding_migration_progress,
                                self.engine,
                                migration_id,
                                expected_lease_owner=owner_id,
                                expected_fencing_token=fencing_token,
                                last_error_code=code,
                                last_error_message=message,
                            )
                        return

                    await asyncio.to_thread(
                        complete_embedding_migration_catch_up_item,
                        self.engine,
                        item.id,
                        config,
                        expected_lease_owner=owner_id,
                        expected_fencing_token=fencing_token,
                        terminal_status=terminal_status,
                        reconciled_version=reconciled_version,
                        reconciled_content_hash=reconciled_hash,
                    )
                    migration = await asyncio.to_thread(
                        get_embedding_migration, self.engine, migration_id
                    )
                    if migration is None:
                        raise MigrationItemNotFound(item.migration_id)
                    cursor = migration.applied_sequence

            migration = await asyncio.to_thread(get_embedding_migration, self.engine, migration_id)
            if migration is None:
                raise MigrationItemNotFound(migration_id)
            current_high_water = await asyncio.to_thread(
                document_change_event_high_water, self.engine
            )
            if migration.applied_sequence >= current_high_water:
                return

    async def _reconcile_catch_up_event(
        self,
        migration: EmbeddingMigrationSnapshot,
        item: EmbeddingMigrationItemSnapshot,
        config: EmbeddingConfiguration,
        owner_id: str,
        fencing_token: int,
        lease_seconds: int,
        through_sequence: int,
    ) -> tuple[str, int | None, str | None]:
        document_id = item.document_id_snapshot
        header = await asyncio.to_thread(read_document_header, self.engine, document_id)
        if header is None or header.status != DocumentStatus.READY.value:
            await self._run_claimed_vector_delete(
                migration.id,
                document_id,
                owner_id,
                fencing_token,
                lease_seconds,
                lambda: self.qdrant.delete_document_points(config.collection_name, document_id),
            )
            return EmbeddingMigrationItemStatus.SUCCEEDED.value, None, None
        if header.chunk_count == 0:
            await self._run_claimed_vector_delete(
                migration.id,
                document_id,
                owner_id,
                fencing_token,
                lease_seconds,
                lambda: self.qdrant.delete_document_points(config.collection_name, document_id),
            )
            return (
                EmbeddingMigrationItemStatus.SUCCEEDED.value,
                header.version,
                header.content_hash,
            )

        async def verify_target_digest() -> None:
            await self._renew_lease(migration.id, owner_id, fencing_token, lease_seconds)
            digest = await self.embedding.get_model_digest(
                force_refresh=True,
                model_name=config.model_name,
            )
            if (
                digest.model_name.strip().lower() != config.model_name
                or digest.digest != config.model_digest
            ):
                raise IndexingServiceError(
                    "migration_target_changed",
                    "The installed target model no longer matches the frozen identity.",
                    409,
                )

        await verify_target_digest()
        fingerprint = hashlib.sha256()
        offset = 0
        processed = 0
        while offset < header.chunk_count:
            chunks = await asyncio.to_thread(
                load_chunk_page,
                self.engine,
                document_id,
                offset=offset,
                limit=self.chunk_batch_size,
            )
            if not chunks:
                break
            for chunk in chunks:
                _update_chunk_fingerprint(
                    fingerprint, chunk.id, chunk.chunk_index, chunk.content_hash
                )

            claim: dict[str, int] = {}

            async def before_upsert(claim_state: dict[str, int] = claim) -> None:
                await self._renew_lease(migration.id, owner_id, fencing_token, lease_seconds)
                try:
                    acquired = await asyncio.to_thread(
                        acquire_vector_work_claim,
                        self.engine,
                        document_id,
                        VectorWorkOwnerKind.MIGRATION,
                        migration.id,
                        lease_seconds=self.claim_lease_seconds,
                        operation_kind=VectorWorkOperationKind.UPSERT,
                        expected_document_version=header.version,
                        expected_content_hash=header.content_hash,
                        through_sequence=through_sequence,
                    )
                except VectorWorkDocumentChanged:
                    raise _SnapshotDocumentChanged from None
                if acquired is None:
                    raise _VectorWorkClaimBusy
                claim_state["token"] = acquired.fencing_token

            async def after_upsert(
                write_completed: bool, claim_state: dict[str, int] = claim
            ) -> None:
                token = claim_state.pop("token", None)
                if token is None:
                    return
                if write_completed:
                    try:
                        await asyncio.to_thread(
                            complete_vector_work_claim,
                            self.engine,
                            document_id,
                            VectorWorkOwnerKind.MIGRATION,
                            migration.id,
                            token,
                        )
                    except VectorWorkClaimLost:
                        await asyncio.to_thread(
                            mark_vector_work_uncertain,
                            self.engine,
                            document_id,
                            VectorWorkOwnerKind.MIGRATION,
                            migration.id,
                            token,
                        )
                        raise
                    await asyncio.to_thread(
                        release_vector_work_claim,
                        self.engine,
                        document_id,
                        VectorWorkOwnerKind.MIGRATION,
                        migration.id,
                        token,
                    )
                else:
                    await asyncio.to_thread(
                        mark_vector_work_uncertain,
                        self.engine,
                        document_id,
                        VectorWorkOwnerKind.MIGRATION,
                        migration.id,
                        token,
                    )

            await index_document_chunk_batch(
                self.embedding,
                self.qdrant,
                config,
                header,
                chunks,
                model_name=config.model_name,
                verify_digest=verify_target_digest,
                verify_before_embed=True,
                before_upsert=before_upsert,
                after_upsert=after_upsert,
                inference_semaphore=self.inference_semaphore,
                retry_upsert_once=True,
            )
            processed += len(chunks)
            offset += len(chunks)

        current_fingerprint = await self._document_chunk_fingerprint(document_id)
        current_header = await asyncio.to_thread(read_document_header, self.engine, document_id)
        if (
            current_header is None
            or current_header.status != DocumentStatus.READY.value
            or current_header.version != header.version
            or current_header.content_hash != header.content_hash
        ):
            raise _SnapshotDocumentChanged
        if processed != header.chunk_count:
            raise IndexingServiceError(
                "migration_snapshot_invalid",
                "The current document chunk set is incomplete.",
                409,
            )
        if fingerprint.hexdigest() != current_fingerprint:
            raise IndexingServiceError(
                "migration_snapshot_invalid",
                "The current document chunk set changed without a matching journal state.",
                409,
            )

        await self._run_claimed_vector_delete(
            migration.id,
            document_id,
            owner_id,
            fencing_token,
            lease_seconds,
            lambda: self.qdrant.delete_older_document_versions(config, document_id, header.version),
        )
        return (
            EmbeddingMigrationItemStatus.SUCCEEDED.value,
            header.version,
            header.content_hash,
        )

    async def _run_claimed_delete(
        self,
        migration: EmbeddingMigrationSnapshot,
        item: EmbeddingMigrationItemSnapshot,
        owner_id: str,
        fencing_token: int,
        lease_seconds: int,
        operation: Callable[[], Awaitable[None]],
    ) -> None:
        document_version = item.document_version
        content_hash = item.content_hash
        if document_version is None or content_hash is None:
            raise IndexingServiceError(
                "migration_snapshot_invalid",
                "Snapshot item is missing its observed document identity.",
                409,
            )
        await self._renew_lease(migration.id, owner_id, fencing_token, lease_seconds)
        high_water = migration.snapshot_high_water_sequence
        if high_water is None or not await asyncio.to_thread(
            snapshot_document_is_current,
            self.engine,
            item.document_id_snapshot,
            document_version,
            content_hash,
            high_water,
        ):
            raise _SnapshotDocumentChanged
        await self._run_claimed_vector_delete(
            migration.id,
            item.document_id_snapshot,
            owner_id,
            fencing_token,
            lease_seconds,
            operation,
        )

    async def _run_claimed_vector_delete(
        self,
        migration_id: str,
        document_id: str,
        owner_id: str,
        fencing_token: int,
        lease_seconds: int,
        operation: Callable[[], Awaitable[None]],
    ) -> None:
        await self._renew_lease(migration_id, owner_id, fencing_token, lease_seconds)
        claim = await asyncio.to_thread(
            acquire_vector_work_claim,
            self.engine,
            document_id,
            VectorWorkOwnerKind.MIGRATION,
            migration_id,
            lease_seconds=self.claim_lease_seconds,
        )
        if claim is None:
            raise _VectorWorkClaimBusy
        try:
            await asyncio.to_thread(
                mark_vector_work_in_flight,
                self.engine,
                document_id,
                VectorWorkOwnerKind.MIGRATION,
                migration_id,
                claim.fencing_token,
                VectorWorkOperationKind.DELETE,
            )
        except Exception:
            await asyncio.to_thread(
                release_vector_work_claim,
                self.engine,
                document_id,
                VectorWorkOwnerKind.MIGRATION,
                migration_id,
                claim.fencing_token,
            )
            raise
        try:
            await operation()
        except QdrantIndexError as exc:
            if exc.outcome_uncertain:
                await asyncio.to_thread(
                    mark_vector_work_uncertain,
                    self.engine,
                    document_id,
                    VectorWorkOwnerKind.MIGRATION,
                    migration_id,
                    claim.fencing_token,
                )
            else:
                await asyncio.to_thread(
                    complete_vector_work_claim,
                    self.engine,
                    document_id,
                    VectorWorkOwnerKind.MIGRATION,
                    migration_id,
                    claim.fencing_token,
                )
                await asyncio.to_thread(
                    release_vector_work_claim,
                    self.engine,
                    document_id,
                    VectorWorkOwnerKind.MIGRATION,
                    migration_id,
                    claim.fencing_token,
                )
            raise
        else:
            await asyncio.to_thread(
                complete_vector_work_claim,
                self.engine,
                document_id,
                VectorWorkOwnerKind.MIGRATION,
                migration_id,
                claim.fencing_token,
            )
            await asyncio.to_thread(
                release_vector_work_claim,
                self.engine,
                document_id,
                VectorWorkOwnerKind.MIGRATION,
                migration_id,
                claim.fencing_token,
            )

    async def _document_chunk_fingerprint(self, document_id: str) -> str:
        fingerprint = hashlib.sha256()
        offset = 0
        while True:
            chunks = await asyncio.to_thread(
                load_chunk_page,
                self.engine,
                document_id,
                offset=offset,
                limit=self.chunk_batch_size,
            )
            if not chunks:
                return fingerprint.hexdigest()
            for chunk in chunks:
                _update_chunk_fingerprint(
                    fingerprint, chunk.id, chunk.chunk_index, chunk.content_hash
                )
            offset += len(chunks)

    async def _renew_lease(
        self,
        migration_id: str,
        owner_id: str,
        fencing_token: int,
        lease_seconds: int,
    ) -> None:
        await asyncio.to_thread(
            renew_embedding_migration_lease,
            self.engine,
            migration_id,
            owner_id,
            fencing_token,
            lease_seconds=lease_seconds,
        )

    async def _set_item_status(
        self, item_id: str, status: str, owner_id: str, fencing_token: int
    ) -> None:
        await asyncio.to_thread(
            update_embedding_migration_item,
            self.engine,
            item_id,
            expected_lease_owner=owner_id,
            expected_fencing_token=fencing_token,
            status=status,
            finished_at=datetime.now(UTC),
        )

    async def _set_item_failure(
        self,
        item_id: str,
        code: str,
        message: str,
        owner_id: str,
        fencing_token: int,
    ) -> None:
        await asyncio.to_thread(
            update_embedding_migration_item,
            self.engine,
            item_id,
            expected_lease_owner=owner_id,
            expected_fencing_token=fencing_token,
            status="failed",
            last_error_code=code,
            last_error_message=message,
            finished_at=datetime.now(UTC),
        )

    async def _fail_migration(
        self,
        migration_id: str,
        target_configuration_id: str,
        owner_id: str,
        fencing_token: int,
        code: str,
        message: str,
    ) -> None:
        await asyncio.to_thread(
            persist_embedding_migration_progress,
            self.engine,
            migration_id,
            expected_lease_owner=owner_id,
            expected_fencing_token=fencing_token,
            state=EmbeddingMigrationState.FAILED.value,
            last_error_code=code,
            last_error_message=message,
        )
        await asyncio.to_thread(
            set_configuration_lifecycle,
            self.engine,
            target_configuration_id,
            "failed",
            error_code=code,
        )
