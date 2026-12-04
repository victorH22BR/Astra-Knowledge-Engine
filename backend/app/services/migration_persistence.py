from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, cast

from sqlalchemy import Table, func, select, update
from sqlalchemy.engine import Connection, CursorResult, Result
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.db.database import Engine
from app.db.models import (
    Document,
    DocumentChangeEvent,
    DocumentChangeEventKind,
    DocumentIndexState,
    DocumentIndexStatus,
    DocumentStatus,
    DocumentVectorWorkClaim,
    EmbeddingConfiguration,
    EmbeddingMigration,
    EmbeddingMigrationItem,
    EmbeddingMigrationItemStatus,
    EmbeddingMigrationState,
    IndexingControl,
    VectorWorkOperationKind,
    VectorWorkOperationState,
    VectorWorkOwnerKind,
    new_id,
    utc_now,
)
from app.services.embedding import (
    EmbeddingConfiguration as EmbeddingConfigurationData,
)
from app.services.embedding import (
    create_embedding_configuration,
)

ACTIVE_MIGRATION_STATES = (
    EmbeddingMigrationState.QUEUED.value,
    EmbeddingMigrationState.PREPARING.value,
    EmbeddingMigrationState.SNAPSHOTTING.value,
    EmbeddingMigrationState.SNAPSHOT_INDEXING.value,
    EmbeddingMigrationState.CATCHING_UP.value,
    EmbeddingMigrationState.VERIFYING.value,
    EmbeddingMigrationState.SWITCHING.value,
)


def _update_rowcount(result: Result[Any]) -> int:
    return cast(CursorResult[Any], result).rowcount


class ActiveMigrationExists(Exception):
    pass


class ActiveMigrationSourceMissing(Exception):
    pass


class MigrationNotFound(Exception):
    pass


class MigrationItemNotFound(Exception):
    pass


class MigrationLeaseLost(Exception):
    pass


class MigrationSnapshotNotComplete(Exception):
    pass


class InvalidMigrationTargetIdentity(ValueError):
    pass


class VectorWorkClaimLost(Exception):
    pass


class VectorWorkClaimUncertain(Exception):
    pass


class VectorWorkDocumentChanged(Exception):
    pass


@dataclass(frozen=True)
class EmbeddingMigrationSnapshot:
    id: str
    source_configuration_id: str
    target_configuration_id: str | None
    requested_target_model_name: str
    frozen_target_configuration_json: str | None
    state: str
    snapshot_generation: int
    snapshot_high_water_sequence: int | None
    snapshot_complete: bool
    snapshot_items_total: int
    snapshot_items_done: int
    applied_sequence: int
    catch_up_high_water_sequence: int | None
    verification_sequence: int | None
    lease_owner: str | None
    lease_expires_at: datetime | None
    last_heartbeat_at: datetime | None
    fencing_token: int
    attempt_count: int
    reset_attempts_count: int
    reset_attempts_requested: bool
    last_reset_at: datetime | None
    last_error_code: str | None
    last_error_message: str | None
    created_at: datetime
    started_at: datetime | None
    updated_at: datetime
    finished_at: datetime | None
    switched_at: datetime | None


@dataclass(frozen=True)
class MigrationItemInput:
    document_id_snapshot: str
    phase: str
    document_version: int | None = None
    content_hash: str | None = None
    snapshot_generation: int | None = None
    event_sequence: int | None = None


@dataclass(frozen=True)
class EmbeddingMigrationItemSnapshot:
    id: str
    migration_id: str
    document_id_snapshot: str
    document_version: int | None
    content_hash: str | None
    snapshot_generation: int | None
    event_sequence: int | None
    phase: str
    status: str
    attempt_count: int
    indexing_run_id: str | None
    indexing_run_item_id: str | None
    last_error_code: str | None
    last_error_message: str | None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


@dataclass(frozen=True)
class DocumentChangeEventSnapshot:
    sequence: int
    document_id_snapshot: str
    event_kind: str
    document_version: int | None
    content_hash: str | None
    created_at: datetime


@dataclass(frozen=True)
class VectorWorkClaimSnapshot:
    document_id_snapshot: str
    owner_kind: str | None
    owner_id: str | None
    fencing_token: int
    lease_expires_at: datetime | None
    operation_kind: str | None
    operation_state: str
    operation_started_at: datetime | None
    created_at: datetime
    updated_at: datetime


def _migration_snapshot(row: EmbeddingMigration) -> EmbeddingMigrationSnapshot:
    return EmbeddingMigrationSnapshot(
        id=row.id,
        source_configuration_id=row.source_configuration_id,
        target_configuration_id=row.target_configuration_id,
        requested_target_model_name=row.requested_target_model_name,
        frozen_target_configuration_json=row.frozen_target_configuration_json,
        state=row.state,
        snapshot_generation=row.snapshot_generation,
        snapshot_high_water_sequence=row.snapshot_high_water_sequence,
        snapshot_complete=row.snapshot_complete,
        snapshot_items_total=row.snapshot_items_total,
        snapshot_items_done=row.snapshot_items_done,
        applied_sequence=row.applied_sequence,
        catch_up_high_water_sequence=row.catch_up_high_water_sequence,
        verification_sequence=row.verification_sequence,
        lease_owner=row.lease_owner,
        lease_expires_at=row.lease_expires_at,
        last_heartbeat_at=row.last_heartbeat_at,
        fencing_token=row.fencing_token,
        attempt_count=row.attempt_count,
        reset_attempts_count=row.reset_attempts_count,
        reset_attempts_requested=row.reset_attempts_requested,
        last_reset_at=row.last_reset_at,
        last_error_code=row.last_error_code,
        last_error_message=row.last_error_message,
        created_at=row.created_at,
        started_at=row.started_at,
        updated_at=row.updated_at,
        finished_at=row.finished_at,
        switched_at=row.switched_at,
    )


def _item_snapshot(row: EmbeddingMigrationItem) -> EmbeddingMigrationItemSnapshot:
    return EmbeddingMigrationItemSnapshot(
        id=row.id,
        migration_id=row.migration_id,
        document_id_snapshot=row.document_id_snapshot,
        document_version=row.document_version,
        content_hash=row.content_hash,
        snapshot_generation=row.snapshot_generation,
        event_sequence=row.event_sequence,
        phase=row.phase,
        status=row.status,
        attempt_count=row.attempt_count,
        indexing_run_id=row.indexing_run_id,
        indexing_run_item_id=row.indexing_run_item_id,
        last_error_code=row.last_error_code,
        last_error_message=row.last_error_message,
        created_at=row.created_at,
        updated_at=row.updated_at,
        started_at=row.started_at,
        finished_at=row.finished_at,
    )


def _event_snapshot(row: DocumentChangeEvent) -> DocumentChangeEventSnapshot:
    return DocumentChangeEventSnapshot(
        sequence=row.sequence,
        document_id_snapshot=row.document_id_snapshot,
        event_kind=row.event_kind,
        document_version=row.document_version,
        content_hash=row.content_hash,
        created_at=row.created_at,
    )


def record_document_change_event(
    session: Session,
    document_id_snapshot: str,
    event_kind: str | DocumentChangeEventKind,
    *,
    document_version: int | None = None,
    content_hash: str | None = None,
) -> None:
    kind = event_kind.value if isinstance(event_kind, DocumentChangeEventKind) else event_kind
    session.add(
        DocumentChangeEvent(
            document_id_snapshot=document_id_snapshot,
            event_kind=kind,
            document_version=document_version,
            content_hash=content_hash,
        )
    )
    session.flush()


def _claim_snapshot(row: Any) -> VectorWorkClaimSnapshot:
    return VectorWorkClaimSnapshot(
        document_id_snapshot=row["document_id_snapshot"],
        owner_kind=row["owner_kind"],
        owner_id=row["owner_id"],
        fencing_token=row["fencing_token"],
        lease_expires_at=row["lease_expires_at"],
        operation_kind=row["operation_kind"],
        operation_state=row["operation_state"],
        operation_started_at=row["operation_started_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _validate_lease_seconds(lease_seconds: int) -> None:
    if lease_seconds < 1:
        raise ValueError("Lease duration must be at least one second")


def _begin_session_immediate(session: Session) -> None:
    session.connection().exec_driver_sql("BEGIN IMMEDIATE")


def create_embedding_migration(
    engine: Engine,
    requested_target_model_name: str,
) -> EmbeddingMigrationSnapshot:
    target_model_name = requested_target_model_name.strip().lower()
    if not target_model_name:
        raise ValueError("A target embedding model name is required")
    migration_id = new_id()
    table = cast(Table, EmbeddingMigration.__table__)
    connection = _begin_immediate(engine)
    try:
        current_time = utc_now()
        source_configuration_id = connection.execute(
            select(IndexingControl.__table__.c.active_configuration_id).where(
                IndexingControl.__table__.c.id == "active"
            )
        ).scalar_one_or_none()
        if source_configuration_id is None:
            connection.rollback()
            raise ActiveMigrationSourceMissing
        source_exists = connection.execute(
            select(EmbeddingConfiguration.__table__.c.configuration_id).where(
                EmbeddingConfiguration.__table__.c.configuration_id == source_configuration_id
            )
        ).first()
        if source_exists is None:
            connection.rollback()
            raise ActiveMigrationSourceMissing
        connection.execute(
            table.insert().values(
                id=migration_id,
                source_configuration_id=source_configuration_id,
                requested_target_model_name=target_model_name,
                state=EmbeddingMigrationState.QUEUED.value,
                snapshot_generation=0,
                snapshot_high_water_sequence=None,
                snapshot_complete=False,
                snapshot_items_total=0,
                snapshot_items_done=0,
                applied_sequence=0,
                catch_up_high_water_sequence=None,
                verification_sequence=None,
                lease_owner=None,
                lease_expires_at=None,
                last_heartbeat_at=None,
                fencing_token=0,
                attempt_count=0,
                reset_attempts_count=0,
                reset_attempts_requested=False,
                last_reset_at=None,
                last_error_code=None,
                last_error_message=None,
                created_at=current_time,
                started_at=None,
                updated_at=current_time,
                finished_at=None,
                switched_at=None,
            )
        )
        connection.commit()
        snapshot = get_embedding_migration(engine, migration_id)
        if snapshot is None:
            raise MigrationNotFound(migration_id)
        return snapshot
    except IntegrityError as exc:
        if connection.in_transaction():
            connection.rollback()
        with Session(engine) as session:
            active = session.scalar(
                select(EmbeddingMigration.id)
                .where(EmbeddingMigration.state.in_(ACTIVE_MIGRATION_STATES))
                .limit(1)
            )
        if active is not None:
            raise ActiveMigrationExists from exc
        raise
    finally:
        connection.close()


def get_embedding_migration(
    engine: Engine,
    migration_id: str,
) -> EmbeddingMigrationSnapshot | None:
    with Session(engine) as session:
        row = session.get(EmbeddingMigration, migration_id)
        return _migration_snapshot(row) if row is not None else None


def get_active_embedding_migration(engine: Engine) -> EmbeddingMigrationSnapshot | None:
    with Session(engine) as session:
        row = session.scalar(
            select(EmbeddingMigration)
            .where(EmbeddingMigration.state.in_(ACTIVE_MIGRATION_STATES))
            .order_by(EmbeddingMigration.created_at, EmbeddingMigration.id)
            .limit(1)
        )
        return _migration_snapshot(row) if row is not None else None


def acquire_embedding_migration_lease(
    engine: Engine,
    migration_id: str,
    owner_id: str,
    *,
    lease_seconds: int,
    now: datetime | None = None,
) -> EmbeddingMigrationSnapshot | None:
    _validate_lease_seconds(lease_seconds)
    if not owner_id:
        raise ValueError("Migration lease owner ID is required")
    table = cast(Table, EmbeddingMigration.__table__)
    connection = _begin_immediate(engine)
    try:
        current_time = now or utc_now()
        expires_at = current_time + timedelta(seconds=lease_seconds)
        row = (
            connection.execute(
                select(
                    table.c.state,
                    table.c.lease_owner,
                    table.c.lease_expires_at,
                    table.c.fencing_token,
                ).where(table.c.id == migration_id)
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            connection.rollback()
            raise MigrationNotFound(migration_id)
        if row["state"] not in ACTIVE_MIGRATION_STATES:
            connection.commit()
            return None
        if row["lease_owner"] is not None and row["lease_expires_at"] > current_time:
            connection.commit()
            return None

        result = connection.execute(
            update(table)
            .where(
                table.c.id == migration_id,
                table.c.fencing_token == row["fencing_token"],
                table.c.state.in_(ACTIVE_MIGRATION_STATES),
            )
            .values(
                lease_owner=owner_id,
                lease_expires_at=expires_at,
                fencing_token=row["fencing_token"] + 1,
                last_heartbeat_at=current_time,
                updated_at=current_time,
            )
        )
        if _update_rowcount(result) != 1:
            connection.rollback()
            return None
        connection.commit()
        snapshot = get_embedding_migration(engine, migration_id)
        if snapshot is None:
            raise MigrationNotFound(migration_id)
        return snapshot
    except Exception:
        if connection.in_transaction():
            connection.rollback()
        raise
    finally:
        connection.close()


def renew_embedding_migration_lease(
    engine: Engine,
    migration_id: str,
    owner_id: str,
    fencing_token: int,
    *,
    lease_seconds: int,
    now: datetime | None = None,
) -> EmbeddingMigrationSnapshot:
    _validate_lease_seconds(lease_seconds)
    table = cast(Table, EmbeddingMigration.__table__)
    connection = _begin_immediate(engine)
    try:
        current_time = now or utc_now()
        result = connection.execute(
            update(table)
            .where(
                table.c.id == migration_id,
                table.c.lease_owner == owner_id,
                table.c.fencing_token == fencing_token,
                table.c.lease_expires_at > current_time,
                table.c.state.in_(ACTIVE_MIGRATION_STATES),
            )
            .values(
                lease_expires_at=current_time + timedelta(seconds=lease_seconds),
                last_heartbeat_at=current_time,
                updated_at=current_time,
            )
        )
        if _update_rowcount(result) != 1:
            connection.rollback()
            raise MigrationLeaseLost(migration_id)
        connection.commit()
        snapshot = get_embedding_migration(engine, migration_id)
        if snapshot is None:
            raise MigrationNotFound(migration_id)
        return snapshot
    except Exception:
        if connection.in_transaction():
            connection.rollback()
        raise
    finally:
        connection.close()


def release_embedding_migration_lease(
    engine: Engine,
    migration_id: str,
    owner_id: str,
    fencing_token: int,
    *,
    now: datetime | None = None,
) -> EmbeddingMigrationSnapshot:
    table = cast(Table, EmbeddingMigration.__table__)
    connection = _begin_immediate(engine)
    try:
        current_time = now or utc_now()
        result = connection.execute(
            update(table)
            .where(
                table.c.id == migration_id,
                table.c.lease_owner == owner_id,
                table.c.fencing_token == fencing_token,
            )
            .values(lease_owner=None, lease_expires_at=None, updated_at=current_time)
        )
        if _update_rowcount(result) != 1:
            connection.rollback()
            raise MigrationLeaseLost(migration_id)
        connection.commit()
        snapshot = get_embedding_migration(engine, migration_id)
        if snapshot is None:
            raise MigrationNotFound(migration_id)
        return snapshot
    except Exception:
        if connection.in_transaction():
            connection.rollback()
        raise
    finally:
        connection.close()


def validate_embedding_migration_fencing_token(
    engine: Engine,
    migration_id: str,
    owner_id: str,
    fencing_token: int,
    *,
    now: datetime | None = None,
) -> bool:
    with engine.connect() as connection:
        current_time = now or utc_now()
        return (
            connection.execute(
                select(EmbeddingMigration.id).where(
                    EmbeddingMigration.id == migration_id,
                    EmbeddingMigration.lease_owner == owner_id,
                    EmbeddingMigration.fencing_token == fencing_token,
                    EmbeddingMigration.lease_expires_at > current_time,
                    EmbeddingMigration.state.in_(ACTIVE_MIGRATION_STATES),
                )
            ).first()
            is not None
        )


def resolve_embedding_migration_target(
    engine: Engine,
    migration_id: str,
    target_configuration_id: str,
    frozen_target_configuration_json: str,
    *,
    expected_lease_owner: str,
    expected_fencing_token: int,
) -> EmbeddingMigrationSnapshot:
    with Session(engine) as session, session.begin():
        _begin_session_immediate(session)
        current_time = utc_now()
        migration = session.get(EmbeddingMigration, migration_id)
        if migration is None:
            raise MigrationNotFound(migration_id)
        target = session.get(EmbeddingConfiguration, target_configuration_id)
        if target is None:
            raise InvalidMigrationTargetIdentity("Target configuration is not registered")
        if target.vector_dimension is None:
            raise InvalidMigrationTargetIdentity("Target configuration has no vector dimension")
        try:
            expected = create_embedding_configuration(
                target.model_name,
                target.model_digest,
                target.vector_dimension,
                prefix_strategy=target.prefix_strategy,
            )
        except ValueError as exc:
            raise InvalidMigrationTargetIdentity(
                "Target configuration identity is invalid"
            ) from exc
        if migration.requested_target_model_name.strip().lower() != expected.model_name:
            raise InvalidMigrationTargetIdentity(
                "Resolved model does not match the requested target model"
            )
        if (
            target.lifecycle_state != "building"
            or migration.source_configuration_id == target.configuration_id
            or expected.configuration_id != target.configuration_id
            or expected.collection_name != target.collection_name
            or expected.configuration_json != target.configuration_json
            or target.configuration_json != frozen_target_configuration_json
            or expected.model_name != target.model_name
            or expected.model_digest != target.model_digest
            or expected.vector_dimension != target.vector_dimension
            or expected.prefix_strategy != target.prefix_strategy
        ):
            raise InvalidMigrationTargetIdentity(
                "Target registry record does not match the frozen configuration"
            )
        if migration.target_configuration_id is not None and (
            migration.target_configuration_id != target_configuration_id
            or migration.frozen_target_configuration_json != frozen_target_configuration_json
        ):
            raise InvalidMigrationTargetIdentity(
                "Migration target identity has already been resolved"
            )
        result = session.execute(
            update(EmbeddingMigration)
            .where(
                EmbeddingMigration.id == migration_id,
                EmbeddingMigration.lease_owner == expected_lease_owner,
                EmbeddingMigration.fencing_token == expected_fencing_token,
                EmbeddingMigration.lease_expires_at > current_time,
                EmbeddingMigration.state.in_(ACTIVE_MIGRATION_STATES),
            )
            .values(
                target_configuration_id=target_configuration_id,
                frozen_target_configuration_json=frozen_target_configuration_json,
                updated_at=current_time,
            )
        )
        if _update_rowcount(result) != 1:
            raise MigrationLeaseLost(migration_id)
        row = session.get(EmbeddingMigration, migration_id, populate_existing=True)
        if row is None:
            raise MigrationNotFound(migration_id)
        return _migration_snapshot(row)


def persist_embedding_migration_progress(
    engine: Engine,
    migration_id: str,
    *,
    expected_lease_owner: str,
    expected_fencing_token: int,
    **changes: object,
) -> EmbeddingMigrationSnapshot:
    allowed_fields = {
        "state",
        "snapshot_generation",
        "snapshot_high_water_sequence",
        "snapshot_complete",
        "verification_sequence",
        "attempt_count",
        "reset_attempts_count",
        "reset_attempts_requested",
        "last_reset_at",
        "last_error_code",
        "last_error_message",
        "started_at",
        "finished_at",
        "switched_at",
    }
    unknown_fields = changes.keys() - allowed_fields
    if unknown_fields:
        raise ValueError(f"Unsupported migration fields: {', '.join(sorted(unknown_fields))}")
    if "state" in changes and changes["state"] not in {
        state.value for state in EmbeddingMigrationState
    }:
        raise ValueError("Invalid migration state")
    if (
        "last_error_message" in changes
        and changes["last_error_message"] is not None
        and not isinstance(changes["last_error_message"], str)
    ):
        raise ValueError("Migration error message must be a string or None")
    with Session(engine) as session, session.begin():
        _begin_session_immediate(session)
        current_time = utc_now()
        values = {
            field: value[:300]
            if field in {"last_error_code", "last_error_message"} and isinstance(value, str)
            else value
            for field, value in changes.items()
        }
        values["updated_at"] = current_time
        result = session.execute(
            update(EmbeddingMigration)
            .where(
                EmbeddingMigration.id == migration_id,
                EmbeddingMigration.lease_owner == expected_lease_owner,
                EmbeddingMigration.fencing_token == expected_fencing_token,
                EmbeddingMigration.lease_expires_at > current_time,
                EmbeddingMigration.state.in_(ACTIVE_MIGRATION_STATES),
            )
            .values(**values)
        )
        if _update_rowcount(result) != 1:
            exists = session.get(EmbeddingMigration, migration_id)
            if exists is None:
                raise MigrationNotFound(migration_id)
            raise MigrationLeaseLost(migration_id)
        row = session.get(EmbeddingMigration, migration_id, populate_existing=True)
        if row is None:
            raise MigrationNotFound(migration_id)
        session.flush()
        return _migration_snapshot(row)


def create_embedding_migration_items(
    engine: Engine,
    migration_id: str,
    items: list[MigrationItemInput],
    *,
    expected_lease_owner: str,
    expected_fencing_token: int,
) -> list[EmbeddingMigrationItemSnapshot]:
    if not items:
        return []
    with Session(engine) as session, session.begin():
        _begin_session_immediate(session)
        current_time = utc_now()
        result = session.execute(
            update(EmbeddingMigration)
            .where(
                EmbeddingMigration.id == migration_id,
                EmbeddingMigration.lease_owner == expected_lease_owner,
                EmbeddingMigration.fencing_token == expected_fencing_token,
                EmbeddingMigration.lease_expires_at > current_time,
                EmbeddingMigration.state.in_(ACTIVE_MIGRATION_STATES),
            )
            .values(updated_at=current_time)
        )
        if _update_rowcount(result) != 1:
            if session.get(EmbeddingMigration, migration_id) is None:
                raise MigrationNotFound(migration_id)
            raise MigrationLeaseLost(migration_id)
        if session.get(EmbeddingMigration, migration_id) is None:
            raise MigrationNotFound(migration_id)
        rows = [
            EmbeddingMigrationItem(
                migration_id=migration_id,
                document_id_snapshot=item.document_id_snapshot,
                document_version=item.document_version,
                content_hash=item.content_hash,
                snapshot_generation=item.snapshot_generation,
                event_sequence=item.event_sequence,
                phase=item.phase,
                status=EmbeddingMigrationItemStatus.PENDING.value,
            )
            for item in items
        ]
        session.add_all(rows)
        session.flush()
        return [_item_snapshot(row) for row in rows]


def begin_embedding_migration_catch_up(
    engine: Engine,
    migration_id: str,
    *,
    expected_lease_owner: str,
    expected_fencing_token: int,
) -> EmbeddingMigrationSnapshot:
    with Session(engine) as session, session.begin():
        _begin_session_immediate(session)
        current_time = utc_now()
        migration = session.get(EmbeddingMigration, migration_id)
        if migration is None:
            raise MigrationNotFound(migration_id)
        if (
            migration.lease_owner != expected_lease_owner
            or migration.fencing_token != expected_fencing_token
            or migration.lease_expires_at is None
            or migration.lease_expires_at <= current_time
        ):
            raise MigrationLeaseLost(migration_id)
        if migration.state == EmbeddingMigrationState.CATCHING_UP.value:
            return _migration_snapshot(migration)
        if (
            migration.state != EmbeddingMigrationState.SNAPSHOT_INDEXING.value
            or not migration.snapshot_complete
            or migration.snapshot_high_water_sequence is None
        ):
            raise MigrationSnapshotNotComplete(migration_id)
        incomplete = session.scalar(
            select(func.count())
            .select_from(EmbeddingMigrationItem)
            .where(
                EmbeddingMigrationItem.migration_id == migration_id,
                EmbeddingMigrationItem.phase == "snapshot",
                EmbeddingMigrationItem.snapshot_generation == migration.snapshot_generation,
                EmbeddingMigrationItem.status.not_in(
                    [
                        EmbeddingMigrationItemStatus.SUCCEEDED.value,
                        EmbeddingMigrationItemStatus.SUPERSEDED.value,
                    ]
                ),
            )
        )
        if incomplete:
            raise MigrationSnapshotNotComplete(migration_id)
        migration.state = EmbeddingMigrationState.CATCHING_UP.value
        migration.applied_sequence = max(
            migration.applied_sequence,
            migration.snapshot_high_water_sequence,
        )
        migration.catch_up_high_water_sequence = migration.applied_sequence
        migration.updated_at = current_time
        session.flush()
        return _migration_snapshot(migration)


def capture_embedding_migration_catch_up_high_water(
    engine: Engine,
    migration_id: str,
    *,
    expected_lease_owner: str,
    expected_fencing_token: int,
) -> EmbeddingMigrationSnapshot:
    with Session(engine) as session, session.begin():
        _begin_session_immediate(session)
        current_time = utc_now()
        migration = session.get(EmbeddingMigration, migration_id)
        if migration is None:
            raise MigrationNotFound(migration_id)
        if (
            migration.lease_owner != expected_lease_owner
            or migration.fencing_token != expected_fencing_token
            or migration.lease_expires_at is None
            or migration.lease_expires_at <= current_time
            or migration.state != EmbeddingMigrationState.CATCHING_UP.value
        ):
            raise MigrationLeaseLost(migration_id)
        journal_high_water = session.scalar(
            select(func.coalesce(func.max(DocumentChangeEvent.sequence), 0))
        )
        through_sequence = max(
            migration.applied_sequence,
            int(journal_high_water or 0),
        )
        migration.catch_up_high_water_sequence = through_sequence
        migration.updated_at = current_time
        session.flush()
        return _migration_snapshot(migration)


def create_catch_up_event_items(
    engine: Engine,
    migration_id: str,
    events: list[DocumentChangeEventSnapshot],
    *,
    expected_lease_owner: str,
    expected_fencing_token: int,
) -> list[EmbeddingMigrationItemSnapshot]:
    if not events:
        return []
    with Session(engine) as session, session.begin():
        _begin_session_immediate(session)
        current_time = utc_now()
        migration = session.get(EmbeddingMigration, migration_id)
        if migration is None:
            raise MigrationNotFound(migration_id)
        if (
            migration.lease_owner != expected_lease_owner
            or migration.fencing_token != expected_fencing_token
            or migration.lease_expires_at is None
            or migration.lease_expires_at <= current_time
            or migration.state != EmbeddingMigrationState.CATCHING_UP.value
            or migration.catch_up_high_water_sequence is None
        ):
            raise MigrationLeaseLost(migration_id)

        items: list[EmbeddingMigrationItem] = []
        for event in events:
            if (
                event.sequence <= migration.applied_sequence
                or event.sequence > migration.catch_up_high_water_sequence
            ):
                raise ValueError("Catch-up event is outside the unacknowledged range")
            item = session.scalar(
                select(EmbeddingMigrationItem).where(
                    EmbeddingMigrationItem.migration_id == migration_id,
                    EmbeddingMigrationItem.phase == "catch_up",
                    EmbeddingMigrationItem.event_sequence == event.sequence,
                )
            )
            if item is None:
                item = EmbeddingMigrationItem(
                    migration_id=migration_id,
                    document_id_snapshot=event.document_id_snapshot,
                    document_version=event.document_version,
                    content_hash=event.content_hash,
                    event_sequence=event.sequence,
                    phase="catch_up",
                    status=EmbeddingMigrationItemStatus.PENDING.value,
                    created_at=current_time,
                    updated_at=current_time,
                )
                session.add(item)
            elif item.document_id_snapshot != event.document_id_snapshot:
                raise ValueError("Catch-up item identity conflicts with the journal event")
            items.append(item)
        session.flush()
        return [_item_snapshot(item) for item in items]


def claim_embedding_migration_catch_up_item(
    engine: Engine,
    item_id: str,
    *,
    expected_lease_owner: str,
    expected_fencing_token: int,
) -> EmbeddingMigrationItemSnapshot | None:
    with Session(engine) as session, session.begin():
        _begin_session_immediate(session)
        current_time = utc_now()
        valid_lease = (
            select(EmbeddingMigration.id)
            .where(
                EmbeddingMigration.id == EmbeddingMigrationItem.migration_id,
                EmbeddingMigration.lease_owner == expected_lease_owner,
                EmbeddingMigration.fencing_token == expected_fencing_token,
                EmbeddingMigration.lease_expires_at > current_time,
                EmbeddingMigration.state == EmbeddingMigrationState.CATCHING_UP.value,
                EmbeddingMigration.catch_up_high_water_sequence
                >= EmbeddingMigrationItem.event_sequence,
                EmbeddingMigration.applied_sequence < EmbeddingMigrationItem.event_sequence,
            )
            .exists()
        )
        result = session.execute(
            update(EmbeddingMigrationItem)
            .where(
                EmbeddingMigrationItem.id == item_id,
                EmbeddingMigrationItem.phase == "catch_up",
                EmbeddingMigrationItem.status.in_(
                    [
                        EmbeddingMigrationItemStatus.PENDING.value,
                        EmbeddingMigrationItemStatus.PROCESSING.value,
                        EmbeddingMigrationItemStatus.FAILED.value,
                        EmbeddingMigrationItemStatus.INTERRUPTED.value,
                    ]
                ),
                valid_lease,
            )
            .values(
                status=EmbeddingMigrationItemStatus.PROCESSING.value,
                attempt_count=EmbeddingMigrationItem.attempt_count + 1,
                started_at=current_time,
                finished_at=None,
                last_error_code=None,
                last_error_message=None,
                updated_at=current_time,
            )
        )
        if _update_rowcount(result) != 1:
            row = session.get(EmbeddingMigrationItem, item_id)
            if row is None:
                raise MigrationItemNotFound(item_id)
            migration = session.get(EmbeddingMigration, row.migration_id)
            if migration is None:
                raise MigrationNotFound(row.migration_id)
            if (
                migration.lease_owner != expected_lease_owner
                or migration.fencing_token != expected_fencing_token
                or migration.lease_expires_at is None
                or migration.lease_expires_at <= current_time
            ):
                raise MigrationLeaseLost(row.migration_id)
            return None
        row = session.get(EmbeddingMigrationItem, item_id, populate_existing=True)
        if row is None:
            raise MigrationItemNotFound(item_id)
        return _item_snapshot(row)


def complete_embedding_migration_catch_up_item(
    engine: Engine,
    item_id: str,
    config: EmbeddingConfigurationData,
    *,
    expected_lease_owner: str,
    expected_fencing_token: int,
    terminal_status: str,
    reconciled_version: int | None,
    reconciled_content_hash: str | None,
) -> EmbeddingMigrationItemSnapshot:
    if terminal_status not in {
        EmbeddingMigrationItemStatus.SUCCEEDED.value,
        EmbeddingMigrationItemStatus.SUPERSEDED.value,
    }:
        raise ValueError("Catch-up completion requires a terminal status")
    with Session(engine) as session, session.begin():
        _begin_session_immediate(session)
        current_time = utc_now()
        item = session.get(EmbeddingMigrationItem, item_id)
        if item is None:
            raise MigrationItemNotFound(item_id)
        migration = session.get(EmbeddingMigration, item.migration_id)
        if migration is None:
            raise MigrationNotFound(item.migration_id)
        if (
            migration.lease_owner != expected_lease_owner
            or migration.fencing_token != expected_fencing_token
            or migration.lease_expires_at is None
            or migration.lease_expires_at <= current_time
            or migration.state != EmbeddingMigrationState.CATCHING_UP.value
            or migration.catch_up_high_water_sequence is None
            or item.phase != "catch_up"
            or item.status != EmbeddingMigrationItemStatus.PROCESSING.value
            or item.event_sequence is None
            or item.event_sequence <= migration.applied_sequence
            or item.event_sequence > migration.catch_up_high_water_sequence
        ):
            raise MigrationLeaseLost(migration.id)

        next_event_sequence = session.scalar(
            select(func.min(DocumentChangeEvent.sequence)).where(
                DocumentChangeEvent.sequence > migration.applied_sequence
            )
        )
        if next_event_sequence != item.event_sequence:
            raise MigrationLeaseLost(migration.id)
        event = session.get(DocumentChangeEvent, item.event_sequence)
        if event is None or event.document_id_snapshot != item.document_id_snapshot:
            raise MigrationLeaseLost(migration.id)

        effective_status = terminal_status
        document = session.get(Document, item.document_id_snapshot)
        has_newer_event = session.scalar(
            select(DocumentChangeEvent.sequence)
            .where(
                DocumentChangeEvent.document_id_snapshot == item.document_id_snapshot,
                DocumentChangeEvent.sequence > migration.catch_up_high_water_sequence,
            )
            .limit(1)
        )
        if terminal_status == EmbeddingMigrationItemStatus.SUCCEEDED.value:
            if reconciled_version is None:
                if document is not None and document.status == DocumentStatus.READY.value:
                    effective_status = EmbeddingMigrationItemStatus.SUPERSEDED.value
            elif (
                document is None
                or document.status != DocumentStatus.READY.value
                or document.version != reconciled_version
                or document.content_hash != reconciled_content_hash
            ):
                effective_status = EmbeddingMigrationItemStatus.SUPERSEDED.value
            if has_newer_event is not None:
                effective_status = EmbeddingMigrationItemStatus.SUPERSEDED.value

        if effective_status == EmbeddingMigrationItemStatus.SUCCEEDED.value:
            target = session.get(EmbeddingConfiguration, config.configuration_id)
            if (
                migration.target_configuration_id != config.configuration_id
                or migration.frozen_target_configuration_json != config.configuration_json
                or target is None
                or target.lifecycle_state != "building"
                or target.configuration_json != config.configuration_json
            ):
                raise InvalidMigrationTargetIdentity(
                    "Catch-up target is not registered as the frozen building configuration"
                )
            if reconciled_version is not None and document is not None:
                state = session.get(
                    DocumentIndexState,
                    (item.document_id_snapshot, config.configuration_id),
                )
                if state is None:
                    state = DocumentIndexState(
                        document_id=item.document_id_snapshot,
                        configuration_id=config.configuration_id,
                        model_name=config.model_name,
                        model_digest=config.model_digest,
                        vector_dimension=config.vector_dimension,
                        document_version=reconciled_version,
                        content_hash=reconciled_content_hash,
                        status=DocumentIndexStatus.INDEXED.value,
                        attempt_count=0,
                        last_indexed_at=current_time,
                        updated_at=current_time,
                    )
                    session.add(state)
                else:
                    if state.document_version > reconciled_version or (
                        state.document_version == reconciled_version
                        and state.content_hash != reconciled_content_hash
                    ):
                        raise InvalidMigrationTargetIdentity(
                            "Catch-up cannot replace a newer or conflicting target document state"
                        )
                    state.model_name = config.model_name
                    state.model_digest = config.model_digest
                    state.vector_dimension = config.vector_dimension
                    state.document_version = reconciled_version
                    state.content_hash = reconciled_content_hash
                    state.status = DocumentIndexStatus.INDEXED.value
                    state.last_indexed_at = current_time
                    state.error_code = None
                    state.error_message = None
                    state.updated_at = current_time

        item.status = effective_status
        item.finished_at = current_time
        item.last_error_code = None
        item.last_error_message = None
        item.updated_at = current_time
        migration.applied_sequence = item.event_sequence
        migration.updated_at = current_time
        session.flush()
        return _item_snapshot(item)


def checkpoint_embedding_migration_catch_up_high_water(
    engine: Engine,
    migration_id: str,
    through_sequence: int,
    *,
    expected_lease_owner: str,
    expected_fencing_token: int,
) -> EmbeddingMigrationSnapshot:
    if through_sequence < 0:
        raise ValueError("Catch-up high-water sequence cannot be negative")
    with Session(engine) as session, session.begin():
        _begin_session_immediate(session)
        current_time = utc_now()
        migration = session.get(EmbeddingMigration, migration_id)
        if migration is None:
            raise MigrationNotFound(migration_id)
        if (
            migration.lease_owner != expected_lease_owner
            or migration.fencing_token != expected_fencing_token
            or migration.lease_expires_at is None
            or migration.lease_expires_at <= current_time
            or migration.state != EmbeddingMigrationState.CATCHING_UP.value
            or migration.catch_up_high_water_sequence != through_sequence
            or migration.applied_sequence > through_sequence
        ):
            raise MigrationLeaseLost(migration_id)
        pending_sequence = session.scalar(
            select(func.min(DocumentChangeEvent.sequence)).where(
                DocumentChangeEvent.sequence > migration.applied_sequence,
                DocumentChangeEvent.sequence <= through_sequence,
            )
        )
        if pending_sequence is not None:
            raise MigrationLeaseLost(migration_id)
        migration.applied_sequence = through_sequence
        migration.updated_at = current_time
        session.flush()
        return _migration_snapshot(migration)


def list_snapshot_migration_work_items(
    engine: Engine,
    migration_id: str,
    snapshot_generation: int,
    *,
    after_id: str | None = None,
    limit: int = 100,
) -> list[EmbeddingMigrationItemSnapshot]:
    if not 1 <= limit <= 1000:
        raise ValueError("Migration item page size must be between 1 and 1000")
    query = select(EmbeddingMigrationItem).where(
        EmbeddingMigrationItem.migration_id == migration_id,
        EmbeddingMigrationItem.phase == "snapshot",
        EmbeddingMigrationItem.snapshot_generation == snapshot_generation,
        EmbeddingMigrationItem.status.in_(
            [
                EmbeddingMigrationItemStatus.PENDING.value,
                EmbeddingMigrationItemStatus.PROCESSING.value,
                EmbeddingMigrationItemStatus.FAILED.value,
                EmbeddingMigrationItemStatus.INTERRUPTED.value,
            ]
        ),
    )
    if after_id is not None:
        query = query.where(EmbeddingMigrationItem.id > after_id)
    query = query.order_by(EmbeddingMigrationItem.id).limit(limit)
    with Session(engine) as session:
        return [_item_snapshot(row) for row in session.scalars(query).all()]


def snapshot_document_is_current(
    engine: Engine,
    document_id_snapshot: str,
    document_version: int,
    content_hash: str,
    snapshot_high_water_sequence: int,
) -> bool:
    with Session(engine) as session:
        document = session.get(Document, document_id_snapshot)
        if (
            document is None
            or document.status != DocumentStatus.READY.value
            or document.version != document_version
            or document.content_hash != content_hash
        ):
            return False
        return (
            session.scalar(
                select(DocumentChangeEvent.sequence)
                .where(
                    DocumentChangeEvent.document_id_snapshot == document_id_snapshot,
                    DocumentChangeEvent.sequence > snapshot_high_water_sequence,
                )
                .limit(1)
            )
            is None
        )


def claim_embedding_migration_item(
    engine: Engine,
    item_id: str,
    *,
    expected_snapshot_generation: int,
    expected_lease_owner: str,
    expected_fencing_token: int,
) -> EmbeddingMigrationItemSnapshot | None:
    with Session(engine) as session, session.begin():
        _begin_session_immediate(session)
        current_time = utc_now()
        valid_lease = (
            select(EmbeddingMigration.id)
            .where(
                EmbeddingMigration.id == EmbeddingMigrationItem.migration_id,
                EmbeddingMigration.lease_owner == expected_lease_owner,
                EmbeddingMigration.fencing_token == expected_fencing_token,
                EmbeddingMigration.lease_expires_at > current_time,
                EmbeddingMigration.state == EmbeddingMigrationState.SNAPSHOT_INDEXING.value,
                EmbeddingMigration.snapshot_complete.is_(True),
                EmbeddingMigration.snapshot_generation == expected_snapshot_generation,
            )
            .exists()
        )
        result = session.execute(
            update(EmbeddingMigrationItem)
            .where(
                EmbeddingMigrationItem.id == item_id,
                EmbeddingMigrationItem.phase == "snapshot",
                EmbeddingMigrationItem.snapshot_generation == expected_snapshot_generation,
                EmbeddingMigrationItem.status.in_(
                    [
                        EmbeddingMigrationItemStatus.PENDING.value,
                        EmbeddingMigrationItemStatus.PROCESSING.value,
                        EmbeddingMigrationItemStatus.FAILED.value,
                        EmbeddingMigrationItemStatus.INTERRUPTED.value,
                    ]
                ),
                valid_lease,
            )
            .values(
                status=EmbeddingMigrationItemStatus.PROCESSING.value,
                attempt_count=EmbeddingMigrationItem.attempt_count + 1,
                started_at=current_time,
                finished_at=None,
                last_error_code=None,
                last_error_message=None,
                updated_at=current_time,
            )
        )
        if _update_rowcount(result) != 1:
            row = session.get(EmbeddingMigrationItem, item_id)
            if row is None:
                raise MigrationItemNotFound(item_id)
            migration = session.get(EmbeddingMigration, row.migration_id)
            if migration is None:
                raise MigrationNotFound(row.migration_id)
            if (
                migration.lease_owner != expected_lease_owner
                or migration.fencing_token != expected_fencing_token
                or migration.lease_expires_at is None
                or migration.lease_expires_at <= current_time
            ):
                raise MigrationLeaseLost(row.migration_id)
            return None
        row = session.get(EmbeddingMigrationItem, item_id, populate_existing=True)
        if row is None:
            raise MigrationItemNotFound(item_id)
        return _item_snapshot(row)


def complete_embedding_migration_snapshot_item(
    engine: Engine,
    item_id: str,
    config: EmbeddingConfigurationData,
    *,
    expected_lease_owner: str,
    expected_fencing_token: int,
    expected_document_version: int,
    expected_content_hash: str,
) -> bool:
    with Session(engine) as session, session.begin():
        _begin_session_immediate(session)
        current_time = utc_now()
        item = session.get(EmbeddingMigrationItem, item_id)
        if item is None:
            raise MigrationItemNotFound(item_id)
        migration = session.get(EmbeddingMigration, item.migration_id)
        if migration is None:
            raise MigrationNotFound(item.migration_id)
        if (
            migration.lease_owner != expected_lease_owner
            or migration.fencing_token != expected_fencing_token
            or migration.lease_expires_at is None
            or migration.lease_expires_at <= current_time
            or migration.state != EmbeddingMigrationState.SNAPSHOT_INDEXING.value
            or not migration.snapshot_complete
            or item.phase != "snapshot"
            or item.snapshot_generation != migration.snapshot_generation
            or item.status != EmbeddingMigrationItemStatus.PROCESSING.value
            or item.document_version != expected_document_version
            or item.content_hash != expected_content_hash
            or migration.snapshot_high_water_sequence is None
        ):
            raise MigrationLeaseLost(migration.id)

        document = session.get(Document, item.document_id_snapshot)
        has_post_watermark_event = session.scalar(
            select(DocumentChangeEvent.sequence)
            .where(
                DocumentChangeEvent.document_id_snapshot == item.document_id_snapshot,
                DocumentChangeEvent.sequence > migration.snapshot_high_water_sequence,
            )
            .limit(1)
        )
        if (
            document is None
            or document.status != DocumentStatus.READY.value
            or document.version != expected_document_version
            or document.content_hash != expected_content_hash
            or has_post_watermark_event is not None
        ):
            item.status = EmbeddingMigrationItemStatus.SUPERSEDED.value
            item.finished_at = current_time
            item.updated_at = current_time
            session.flush()
            return False

        target = session.get(EmbeddingConfiguration, config.configuration_id)
        if (
            migration.target_configuration_id != config.configuration_id
            or migration.frozen_target_configuration_json != config.configuration_json
            or target is None
            or target.lifecycle_state != "building"
            or target.configuration_json != config.configuration_json
        ):
            raise InvalidMigrationTargetIdentity("Snapshot target is not registered as building")
        state = session.get(
            DocumentIndexState,
            (item.document_id_snapshot, config.configuration_id),
        )
        if state is None:
            state = DocumentIndexState(
                document_id=item.document_id_snapshot,
                configuration_id=config.configuration_id,
                model_name=config.model_name,
                model_digest=config.model_digest,
                vector_dimension=config.vector_dimension,
                document_version=expected_document_version,
                content_hash=expected_content_hash,
                status=DocumentIndexStatus.INDEXED.value,
                attempt_count=0,
                last_indexed_at=current_time,
                updated_at=current_time,
            )
            session.add(state)
        elif state.document_version > expected_document_version or (
            state.document_version == expected_document_version
            and state.content_hash != expected_content_hash
        ):
            raise InvalidMigrationTargetIdentity(
                "Target indexing state is newer than or conflicts with the snapshot document"
            )
        else:
            state.model_name = config.model_name
            state.model_digest = config.model_digest
            state.vector_dimension = config.vector_dimension
            state.document_version = expected_document_version
            state.content_hash = expected_content_hash
            state.status = DocumentIndexStatus.INDEXED.value
            state.last_indexed_at = current_time
            state.error_code = None
            state.error_message = None
            state.updated_at = current_time

        item.status = EmbeddingMigrationItemStatus.SUCCEEDED.value
        item.finished_at = current_time
        item.updated_at = current_time
        session.flush()
        return True


def get_embedding_migration_item(
    engine: Engine,
    item_id: str,
) -> EmbeddingMigrationItemSnapshot | None:
    with Session(engine) as session:
        row = session.get(EmbeddingMigrationItem, item_id)
        return _item_snapshot(row) if row is not None else None


def list_embedding_migration_items(
    engine: Engine,
    migration_id: str,
    *,
    phase: str | None = None,
    status: str | None = None,
    after_id: str | None = None,
    limit: int = 100,
) -> list[EmbeddingMigrationItemSnapshot]:
    if not 1 <= limit <= 1000:
        raise ValueError("Migration item page size must be between 1 and 1000")
    query = select(EmbeddingMigrationItem).where(
        EmbeddingMigrationItem.migration_id == migration_id
    )
    if phase is not None:
        query = query.where(EmbeddingMigrationItem.phase == phase)
    if status is not None:
        query = query.where(EmbeddingMigrationItem.status == status)
    if after_id is not None:
        query = query.where(EmbeddingMigrationItem.id > after_id)
    query = query.order_by(EmbeddingMigrationItem.id).limit(limit)
    with Session(engine) as session:
        return [_item_snapshot(row) for row in session.scalars(query).all()]


def update_embedding_migration_item(
    engine: Engine,
    item_id: str,
    *,
    expected_lease_owner: str,
    expected_fencing_token: int,
    **changes: object,
) -> EmbeddingMigrationItemSnapshot:
    allowed_fields = {
        "status",
        "attempt_count",
        "indexing_run_id",
        "indexing_run_item_id",
        "last_error_code",
        "last_error_message",
        "started_at",
        "finished_at",
    }
    unknown_fields = changes.keys() - allowed_fields
    if unknown_fields:
        raise ValueError(f"Unsupported migration item fields: {', '.join(sorted(unknown_fields))}")
    valid_statuses = {status.value for status in EmbeddingMigrationItemStatus}
    if "status" in changes and changes["status"] not in valid_statuses:
        raise ValueError("Invalid migration item status")
    with Session(engine) as session, session.begin():
        _begin_session_immediate(session)
        current_time = utc_now()
        values = {
            field: value[:300]
            if field in {"last_error_code", "last_error_message"} and isinstance(value, str)
            else value
            for field, value in changes.items()
        }
        values["updated_at"] = current_time
        valid_lease = (
            select(EmbeddingMigration.id)
            .where(
                EmbeddingMigration.id == EmbeddingMigrationItem.migration_id,
                EmbeddingMigration.lease_owner == expected_lease_owner,
                EmbeddingMigration.fencing_token == expected_fencing_token,
                EmbeddingMigration.lease_expires_at > current_time,
                EmbeddingMigration.state.in_(ACTIVE_MIGRATION_STATES),
            )
            .exists()
        )
        result = session.execute(
            update(EmbeddingMigrationItem)
            .where(EmbeddingMigrationItem.id == item_id, valid_lease)
            .values(**values)
        )
        if _update_rowcount(result) != 1:
            row = session.get(EmbeddingMigrationItem, item_id)
            if row is None:
                raise MigrationItemNotFound(item_id)
            raise MigrationLeaseLost(row.migration_id)
        row = session.get(EmbeddingMigrationItem, item_id, populate_existing=True)
        if row is None:
            raise MigrationItemNotFound(item_id)
        session.flush()
        return _item_snapshot(row)


def document_change_event_high_water(engine: Engine) -> int:
    with Session(engine) as session:
        return session.scalar(select(func.coalesce(func.max(DocumentChangeEvent.sequence), 0))) or 0


def earliest_document_change_event_sequence(engine: Engine) -> int | None:
    with Session(engine) as session:
        return session.scalar(select(func.min(DocumentChangeEvent.sequence)))


def list_document_change_events(
    engine: Engine,
    *,
    after_sequence: int = 0,
    through_sequence: int,
    limit: int = 100,
) -> list[DocumentChangeEventSnapshot]:
    if after_sequence < 0:
        raise ValueError("Event cursor cannot be negative")
    if through_sequence < 0:
        raise ValueError("Event high-water sequence cannot be negative")
    if through_sequence < after_sequence:
        raise ValueError("Event high-water sequence cannot precede the cursor")
    if not 1 <= limit <= 1000:
        raise ValueError("Event page size must be between 1 and 1000")
    if through_sequence == after_sequence:
        return []
    query = (
        select(DocumentChangeEvent)
        .where(DocumentChangeEvent.sequence > after_sequence)
        .where(DocumentChangeEvent.sequence <= through_sequence)
        .order_by(DocumentChangeEvent.sequence)
        .limit(limit)
    )
    with Session(engine) as session:
        rows = list(session.scalars(query).all())
    return [_event_snapshot(row) for row in rows]


def _begin_immediate(engine: Engine) -> Connection:
    connection = engine.connect()
    try:
        connection.exec_driver_sql("BEGIN IMMEDIATE")
    except Exception:
        connection.close()
        raise
    return connection


def acquire_vector_work_claim(
    engine: Engine,
    document_id_snapshot: str,
    owner_kind: str | VectorWorkOwnerKind,
    owner_id: str,
    *,
    lease_seconds: int,
    operation_kind: str | VectorWorkOperationKind | None = None,
    expected_document_version: int | None = None,
    expected_content_hash: str | None = None,
    through_sequence: int | None = None,
    now: datetime | None = None,
) -> VectorWorkClaimSnapshot | None:
    _validate_lease_seconds(lease_seconds)
    kind = owner_kind.value if isinstance(owner_kind, VectorWorkOwnerKind) else owner_kind
    if kind not in {value.value for value in VectorWorkOwnerKind}:
        raise ValueError("Invalid vector-work claim owner kind")
    if not owner_id:
        raise ValueError("Vector-work claim owner ID is required")
    operation = (
        operation_kind.value
        if isinstance(operation_kind, VectorWorkOperationKind)
        else operation_kind
    )
    if operation is not None and operation not in {
        value.value for value in VectorWorkOperationKind
    }:
        raise ValueError("Invalid vector-work operation kind")
    snapshot_identity_supplied = any(
        value is not None
        for value in (expected_document_version, expected_content_hash, through_sequence)
    )
    if snapshot_identity_supplied and (
        expected_document_version is None
        or expected_content_hash is None
        or through_sequence is None
        or operation != VectorWorkOperationKind.UPSERT.value
        or kind != VectorWorkOwnerKind.MIGRATION.value
    ):
        raise ValueError("Snapshot validation requires a migration upsert claim identity")
    table = cast(Table, DocumentVectorWorkClaim.__table__)
    connection = _begin_immediate(engine)
    try:
        current_time = now or utc_now()
        expires_at = current_time + timedelta(seconds=lease_seconds)
        if snapshot_identity_supplied:
            document_is_current = connection.execute(
                select(Document.id).where(
                    Document.id == document_id_snapshot,
                    Document.status == DocumentStatus.READY.value,
                    Document.version == expected_document_version,
                    Document.content_hash == expected_content_hash,
                )
            ).first()
            has_post_watermark_event = connection.execute(
                select(DocumentChangeEvent.sequence)
                .where(
                    DocumentChangeEvent.document_id_snapshot == document_id_snapshot,
                    DocumentChangeEvent.sequence > through_sequence,
                )
                .limit(1)
            ).first()
            if document_is_current is None or has_post_watermark_event is not None:
                connection.commit()
                raise VectorWorkDocumentChanged(document_id_snapshot)

        row = (
            connection.execute(
                select(table).where(table.c.document_id_snapshot == document_id_snapshot)
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            values = {
                "document_id_snapshot": document_id_snapshot,
                "owner_kind": kind,
                "owner_id": owner_id,
                "fencing_token": 1,
                "lease_expires_at": expires_at,
                "operation_kind": operation,
                "operation_state": (
                    VectorWorkOperationState.IN_FLIGHT.value
                    if operation
                    else VectorWorkOperationState.IDLE.value
                ),
                "operation_started_at": current_time if operation else None,
                "created_at": current_time,
                "updated_at": current_time,
            }
            connection.execute(table.insert().values(**values))
            connection.commit()
            return _claim_snapshot(values)

        if row["operation_state"] == VectorWorkOperationState.UNCERTAIN.value:
            connection.commit()
            raise VectorWorkClaimUncertain(document_id_snapshot)
        if row["operation_state"] == VectorWorkOperationState.IN_FLIGHT.value:
            if row["lease_expires_at"] is not None and row["lease_expires_at"] <= current_time:
                connection.execute(
                    update(table)
                    .where(
                        table.c.document_id_snapshot == document_id_snapshot,
                        table.c.fencing_token == row["fencing_token"],
                        table.c.operation_state == VectorWorkOperationState.IN_FLIGHT.value,
                    )
                    .values(
                        operation_state=VectorWorkOperationState.UNCERTAIN.value,
                        updated_at=current_time,
                    )
                )
                connection.commit()
                raise VectorWorkClaimUncertain(document_id_snapshot)
            connection.commit()
            return None

        if row["lease_expires_at"] is not None and row["lease_expires_at"] > current_time:
            connection.commit()
            return None

        next_token = row["fencing_token"] + 1
        connection.execute(
            update(table)
            .where(
                table.c.document_id_snapshot == document_id_snapshot,
                table.c.fencing_token == row["fencing_token"],
                table.c.operation_state == VectorWorkOperationState.IDLE.value,
            )
            .values(
                owner_kind=kind,
                owner_id=owner_id,
                fencing_token=next_token,
                lease_expires_at=expires_at,
                operation_kind=operation,
                operation_state=(
                    VectorWorkOperationState.IN_FLIGHT.value
                    if operation
                    else VectorWorkOperationState.IDLE.value
                ),
                operation_started_at=current_time if operation else None,
                updated_at=current_time,
            )
        )
        claim = {
            "document_id_snapshot": document_id_snapshot,
            "owner_kind": kind,
            "owner_id": owner_id,
            "fencing_token": next_token,
            "lease_expires_at": expires_at,
            "operation_kind": operation,
            "operation_state": (
                VectorWorkOperationState.IN_FLIGHT.value
                if operation
                else VectorWorkOperationState.IDLE.value
            ),
            "operation_started_at": current_time if operation else None,
            "created_at": row["created_at"],
            "updated_at": current_time,
        }
        connection.commit()
        return _claim_snapshot(claim)
    except Exception:
        if connection.in_transaction():
            connection.rollback()
        raise
    finally:
        connection.close()


def get_vector_work_claim(
    engine: Engine,
    document_id_snapshot: str,
) -> VectorWorkClaimSnapshot | None:
    table = cast(Table, DocumentVectorWorkClaim.__table__)
    with engine.connect() as connection:
        row = (
            connection.execute(
                select(table).where(table.c.document_id_snapshot == document_id_snapshot)
            )
            .mappings()
            .one_or_none()
        )
        return _claim_snapshot(row) if row is not None else None


def renew_vector_work_claim(
    engine: Engine,
    document_id_snapshot: str,
    owner_kind: str | VectorWorkOwnerKind,
    owner_id: str,
    fencing_token: int,
    *,
    lease_seconds: int,
    now: datetime | None = None,
) -> VectorWorkClaimSnapshot:
    _validate_lease_seconds(lease_seconds)
    kind = owner_kind.value if isinstance(owner_kind, VectorWorkOwnerKind) else owner_kind
    table = cast(Table, DocumentVectorWorkClaim.__table__)
    connection = _begin_immediate(engine)
    try:
        current_time = now or utc_now()
        row = (
            connection.execute(
                select(table).where(
                    table.c.document_id_snapshot == document_id_snapshot,
                    table.c.owner_kind == kind,
                    table.c.owner_id == owner_id,
                    table.c.fencing_token == fencing_token,
                    table.c.lease_expires_at > current_time,
                    table.c.operation_state.in_(
                        [
                            VectorWorkOperationState.IDLE.value,
                            VectorWorkOperationState.IN_FLIGHT.value,
                        ]
                    ),
                )
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            connection.rollback()
            raise VectorWorkClaimLost(document_id_snapshot)
        expires_at = current_time + timedelta(seconds=lease_seconds)
        connection.execute(
            update(table)
            .where(
                table.c.document_id_snapshot == document_id_snapshot,
                table.c.owner_kind == kind,
                table.c.owner_id == owner_id,
                table.c.fencing_token == fencing_token,
            )
            .values(lease_expires_at=expires_at, updated_at=current_time)
        )
        result = dict(row)
        result["lease_expires_at"] = expires_at
        result["updated_at"] = current_time
        connection.commit()
        return _claim_snapshot(result)
    except Exception:
        if connection.in_transaction():
            connection.rollback()
        raise
    finally:
        connection.close()


def mark_vector_work_in_flight(
    engine: Engine,
    document_id_snapshot: str,
    owner_kind: str | VectorWorkOwnerKind,
    owner_id: str,
    fencing_token: int,
    operation_kind: str | VectorWorkOperationKind,
    *,
    now: datetime | None = None,
) -> VectorWorkClaimSnapshot:
    kind = owner_kind.value if isinstance(owner_kind, VectorWorkOwnerKind) else owner_kind
    operation = (
        operation_kind.value
        if isinstance(operation_kind, VectorWorkOperationKind)
        else operation_kind
    )
    if operation not in {value.value for value in VectorWorkOperationKind}:
        raise ValueError("Invalid vector-work operation kind")
    table = cast(Table, DocumentVectorWorkClaim.__table__)
    connection = _begin_immediate(engine)
    try:
        current_time = now or utc_now()
        result = connection.execute(
            update(table)
            .where(
                table.c.document_id_snapshot == document_id_snapshot,
                table.c.owner_kind == kind,
                table.c.owner_id == owner_id,
                table.c.fencing_token == fencing_token,
                table.c.lease_expires_at > current_time,
                table.c.operation_state == VectorWorkOperationState.IDLE.value,
            )
            .values(
                operation_kind=operation,
                operation_state=VectorWorkOperationState.IN_FLIGHT.value,
                operation_started_at=current_time,
                updated_at=current_time,
            )
        )
        if _update_rowcount(result) != 1:
            connection.rollback()
            raise VectorWorkClaimLost(document_id_snapshot)
        row = (
            connection.execute(
                select(table).where(table.c.document_id_snapshot == document_id_snapshot)
            )
            .mappings()
            .one()
        )
        snapshot = _claim_snapshot(row)
        connection.commit()
        return snapshot
    except Exception:
        if connection.in_transaction():
            connection.rollback()
        raise
    finally:
        connection.close()


def complete_vector_work_claim(
    engine: Engine,
    document_id_snapshot: str,
    owner_kind: str | VectorWorkOwnerKind,
    owner_id: str,
    fencing_token: int,
    *,
    now: datetime | None = None,
) -> VectorWorkClaimSnapshot:
    kind = owner_kind.value if isinstance(owner_kind, VectorWorkOwnerKind) else owner_kind
    table = cast(Table, DocumentVectorWorkClaim.__table__)
    connection = _begin_immediate(engine)
    try:
        current_time = now or utc_now()
        result = connection.execute(
            update(table)
            .where(
                table.c.document_id_snapshot == document_id_snapshot,
                table.c.owner_kind == kind,
                table.c.owner_id == owner_id,
                table.c.fencing_token == fencing_token,
                table.c.lease_expires_at > current_time,
                table.c.operation_state == VectorWorkOperationState.IN_FLIGHT.value,
            )
            .values(
                operation_kind=None,
                operation_state=VectorWorkOperationState.IDLE.value,
                operation_started_at=None,
                updated_at=current_time,
            )
        )
        if _update_rowcount(result) != 1:
            connection.rollback()
            raise VectorWorkClaimLost(document_id_snapshot)
        row = (
            connection.execute(
                select(table).where(table.c.document_id_snapshot == document_id_snapshot)
            )
            .mappings()
            .one()
        )
        snapshot = _claim_snapshot(row)
        connection.commit()
        return snapshot
    except Exception:
        if connection.in_transaction():
            connection.rollback()
        raise
    finally:
        connection.close()


def mark_vector_work_uncertain(
    engine: Engine,
    document_id_snapshot: str,
    owner_kind: str | VectorWorkOwnerKind,
    owner_id: str,
    fencing_token: int,
    *,
    now: datetime | None = None,
) -> VectorWorkClaimSnapshot:
    kind = owner_kind.value if isinstance(owner_kind, VectorWorkOwnerKind) else owner_kind
    table = cast(Table, DocumentVectorWorkClaim.__table__)
    connection = _begin_immediate(engine)
    try:
        current_time = now or utc_now()
        result = connection.execute(
            update(table)
            .where(
                table.c.document_id_snapshot == document_id_snapshot,
                table.c.owner_kind == kind,
                table.c.owner_id == owner_id,
                table.c.fencing_token == fencing_token,
                table.c.operation_state == VectorWorkOperationState.IN_FLIGHT.value,
            )
            .values(
                operation_state=VectorWorkOperationState.UNCERTAIN.value,
                updated_at=current_time,
            )
        )
        if _update_rowcount(result) != 1:
            connection.rollback()
            raise VectorWorkClaimLost(document_id_snapshot)
        row = (
            connection.execute(
                select(table).where(table.c.document_id_snapshot == document_id_snapshot)
            )
            .mappings()
            .one()
        )
        snapshot = _claim_snapshot(row)
        connection.commit()
        return snapshot
    except Exception:
        if connection.in_transaction():
            connection.rollback()
        raise
    finally:
        connection.close()


def validate_vector_work_fencing_token(
    engine: Engine,
    document_id_snapshot: str,
    owner_kind: str | VectorWorkOwnerKind,
    owner_id: str,
    fencing_token: int,
    *,
    now: datetime | None = None,
) -> bool:
    kind = owner_kind.value if isinstance(owner_kind, VectorWorkOwnerKind) else owner_kind
    table = cast(Table, DocumentVectorWorkClaim.__table__)
    with engine.connect() as connection:
        current_time = now or utc_now()
        return (
            connection.execute(
                select(table.c.document_id_snapshot).where(
                    table.c.document_id_snapshot == document_id_snapshot,
                    table.c.owner_kind == kind,
                    table.c.owner_id == owner_id,
                    table.c.fencing_token == fencing_token,
                    table.c.lease_expires_at > current_time,
                    table.c.operation_state.in_(
                        [
                            VectorWorkOperationState.IDLE.value,
                            VectorWorkOperationState.IN_FLIGHT.value,
                        ]
                    ),
                )
            ).first()
            is not None
        )


def _release_vector_work_claim(
    engine: Engine,
    document_id_snapshot: str,
    owner_kind: str | VectorWorkOwnerKind,
    owner_id: str,
    fencing_token: int,
    *,
    allow_uncertain: bool,
    now: datetime | None = None,
) -> VectorWorkClaimSnapshot:
    kind = owner_kind.value if isinstance(owner_kind, VectorWorkOwnerKind) else owner_kind
    table = cast(Table, DocumentVectorWorkClaim.__table__)
    allowed_states = [VectorWorkOperationState.IDLE.value]
    if allow_uncertain:
        allowed_states.append(VectorWorkOperationState.UNCERTAIN.value)
    connection = _begin_immediate(engine)
    try:
        current_time = now or utc_now()
        result = connection.execute(
            update(table)
            .where(
                table.c.document_id_snapshot == document_id_snapshot,
                table.c.owner_kind == kind,
                table.c.owner_id == owner_id,
                table.c.fencing_token == fencing_token,
                table.c.operation_state.in_(allowed_states),
            )
            .values(
                owner_kind=None,
                owner_id=None,
                lease_expires_at=None,
                operation_kind=None,
                operation_state=VectorWorkOperationState.IDLE.value,
                operation_started_at=None,
                updated_at=current_time,
            )
        )
        if _update_rowcount(result) != 1:
            connection.rollback()
            raise VectorWorkClaimLost(document_id_snapshot)
        row = (
            connection.execute(
                select(table).where(table.c.document_id_snapshot == document_id_snapshot)
            )
            .mappings()
            .one()
        )
        snapshot = _claim_snapshot(row)
        connection.commit()
        return snapshot
    except Exception:
        if connection.in_transaction():
            connection.rollback()
        raise
    finally:
        connection.close()


def release_vector_work_claim(
    engine: Engine,
    document_id_snapshot: str,
    owner_kind: str | VectorWorkOwnerKind,
    owner_id: str,
    fencing_token: int,
    *,
    now: datetime | None = None,
) -> VectorWorkClaimSnapshot:
    return _release_vector_work_claim(
        engine,
        document_id_snapshot,
        owner_kind,
        owner_id,
        fencing_token,
        allow_uncertain=False,
        now=now,
    )


def resolve_uncertain_vector_work_claim(
    engine: Engine,
    document_id_snapshot: str,
    owner_kind: str | VectorWorkOwnerKind,
    owner_id: str,
    fencing_token: int,
    *,
    now: datetime | None = None,
) -> VectorWorkClaimSnapshot:
    return _release_vector_work_claim(
        engine,
        document_id_snapshot,
        owner_kind,
        owner_id,
        fencing_token,
        allow_uncertain=True,
        now=now,
    )
