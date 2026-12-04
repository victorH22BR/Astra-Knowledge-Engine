from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier, Event, Thread

import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

import app.services.migration_persistence as migration_persistence
from app.db.database import create_database_engine, initialize_database
from app.db.models import (
    DocumentChangeEvent,
    EmbeddingConfiguration,
    EmbeddingMigration,
    EmbeddingMigrationState,
    IndexingControl,
    VectorWorkOperationKind,
    VectorWorkOwnerKind,
)
from app.services.embedding import create_embedding_configuration
from app.services.migration_persistence import (
    ActiveMigrationExists,
    ActiveMigrationSourceMissing,
    InvalidMigrationTargetIdentity,
    MigrationItemInput,
    MigrationLeaseLost,
    VectorWorkClaimLost,
    VectorWorkClaimUncertain,
    acquire_embedding_migration_lease,
    acquire_vector_work_claim,
    create_embedding_migration,
    create_embedding_migration_items,
    document_change_event_high_water,
    earliest_document_change_event_sequence,
    get_active_embedding_migration,
    get_embedding_migration,
    get_embedding_migration_item,
    get_vector_work_claim,
    list_document_change_events,
    list_embedding_migration_items,
    mark_vector_work_in_flight,
    persist_embedding_migration_progress,
    release_embedding_migration_lease,
    release_vector_work_claim,
    renew_embedding_migration_lease,
    renew_vector_work_claim,
    resolve_embedding_migration_target,
    resolve_uncertain_vector_work_claim,
    update_embedding_migration_item,
    validate_embedding_migration_fencing_token,
    validate_vector_work_fencing_token,
)


@pytest.fixture
def engine(tmp_path):
    database_engine = create_database_engine(f"sqlite:///{tmp_path / 'migration.db'}")
    initialize_database(database_engine)
    yield database_engine
    database_engine.dispose()


def _insert_configuration(engine, configuration_id: str, *, lifecycle: str = "active") -> None:
    with Session(engine) as session, session.begin():
        session.add(
            EmbeddingConfiguration(
                configuration_id=configuration_id,
                collection_name=f"collection-{configuration_id}",
                configuration_json=f'{{"configuration_id":"{configuration_id}"}}',
                model_name="model",
                model_digest="digest",
                vector_dimension=3,
                prefix_strategy="test_v1",
                lifecycle_state=lifecycle,
            )
        )


def _insert_target_configuration(
    engine,
    model_digest: str = "a" * 64,
    *,
    model_name: str = "target-model",
):
    configuration = create_embedding_configuration(
        model_name,
        model_digest,
        3,
        prefix_strategy="none_v1",
    )
    with Session(engine) as session, session.begin():
        session.add(
            EmbeddingConfiguration(
                configuration_id=configuration.configuration_id,
                collection_name=configuration.collection_name,
                configuration_json=configuration.configuration_json,
                model_name=configuration.model_name,
                model_digest=configuration.model_digest,
                vector_dimension=configuration.vector_dimension,
                prefix_strategy=configuration.prefix_strategy,
                lifecycle_state="building",
            )
        )
    return configuration


def _set_active_configuration(engine, configuration_id: str) -> None:
    with Session(engine) as session, session.begin():
        session.add(
            IndexingControl(
                id="active",
                active_configuration_id=configuration_id,
            )
        )


def _migration(engine):
    _insert_configuration(engine, "source-config")
    _set_active_configuration(engine, "source-config")
    return create_embedding_migration(engine, "Target-Model")


def _migration_lease(engine, migration_id: str):
    lease = acquire_embedding_migration_lease(engine, migration_id, "test-worker", lease_seconds=60)
    assert lease is not None
    return lease


def _insert_change_event(
    engine,
    document_id_snapshot: str,
    event_kind: str,
    *,
    document_version: int | None = None,
    content_hash: str | None = None,
):
    with Session(engine) as session, session.begin():
        event = DocumentChangeEvent(
            document_id_snapshot=document_id_snapshot,
            event_kind=event_kind,
            document_version=document_version,
            content_hash=content_hash,
        )
        session.add(event)
        session.flush()
        sequence = event.sequence
    return list_document_change_events(
        engine,
        after_sequence=sequence - 1,
        through_sequence=sequence,
        limit=1,
    )[0]


def _run_waiting_for_writer(
    engine,
    clock: list[datetime],
    operation: Callable[[], object],
) -> tuple[object | None, Exception | None]:
    blocker = engine.connect()
    blocker.exec_driver_sql("BEGIN IMMEDIATE")
    begin_attempted = Event()
    result: list[object] = []
    errors: list[Exception] = []

    def observe_begin(_connection, _cursor, statement, _parameters, _context, _executemany):
        if statement.strip().upper() == "BEGIN IMMEDIATE":
            begin_attempted.set()

    def run_operation() -> None:
        try:
            result.append(operation())
        except Exception as exc:
            errors.append(exc)

    event.listen(engine, "before_cursor_execute", observe_begin)
    thread = Thread(target=run_operation)
    try:
        thread.start()
        assert begin_attempted.wait(timeout=5)
        thread.join(timeout=0.1)
        assert thread.is_alive()
        clock[0] += timedelta(seconds=2)
        blocker.commit()
        thread.join(timeout=5)
        assert not thread.is_alive()
    finally:
        if blocker.in_transaction():
            blocker.rollback()
        if thread.is_alive():
            thread.join(timeout=5)
        event.remove(engine, "before_cursor_execute", observe_begin)
        blocker.close()
    return (result[0] if result else None, errors[0] if errors else None)


def test_create_active_migration_is_source_snapshotted_and_unique(engine, tmp_path):
    migration = _migration(engine)

    assert migration.state == EmbeddingMigrationState.QUEUED.value
    assert migration.source_configuration_id == "source-config"
    assert migration.requested_target_model_name == "target-model"
    assert get_active_embedding_migration(engine) == migration

    with pytest.raises(ActiveMigrationExists):
        create_embedding_migration(engine, "another-model")

    empty_engine = create_database_engine(f"sqlite:///{tmp_path / 'empty.db'}")
    initialize_database(empty_engine)
    try:
        with pytest.raises(ActiveMigrationSourceMissing):
            create_embedding_migration(empty_engine, "model")
    finally:
        empty_engine.dispose()


def test_state_transitions_are_constrained_and_progress_rolls_back(engine):
    migration = _migration(engine)
    lease = _migration_lease(engine, migration.id)

    with pytest.raises(IntegrityError):
        persist_embedding_migration_progress(
            engine,
            migration.id,
            expected_lease_owner="test-worker",
            expected_fencing_token=lease.fencing_token,
            state=EmbeddingMigrationState.SNAPSHOT_INDEXING.value,
        )
    assert get_embedding_migration(engine, migration.id).state == EmbeddingMigrationState.QUEUED

    persist_embedding_migration_progress(
        engine,
        migration.id,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
        state=EmbeddingMigrationState.PREPARING.value,
    )
    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE embedding_migrations SET snapshot_items_total=1, "
                    "snapshot_items_done=0 WHERE id=:migration_id"
                ),
                {"migration_id": migration.id},
            )
    with pytest.raises(ValueError, match="Unsupported migration fields"):
        persist_embedding_migration_progress(
            engine,
            migration.id,
            expected_lease_owner="test-worker",
            expected_fencing_token=lease.fencing_token,
            snapshot_items_total=1,
        )
    current = get_embedding_migration(engine, migration.id)
    assert current.state == EmbeddingMigrationState.PREPARING
    assert current.snapshot_items_total == 0
    assert current.snapshot_items_done == 0

    with pytest.raises(ValueError, match="Unsupported migration fields"):
        persist_embedding_migration_progress(
            engine,
            migration.id,
            expected_lease_owner="test-worker",
            expected_fencing_token=lease.fencing_token,
            source_configuration_id="other",
        )


def test_target_configuration_identity_is_write_once(engine):
    migration = _migration(engine)
    lease = _migration_lease(engine, migration.id)
    target = _insert_target_configuration(engine)

    resolved = resolve_embedding_migration_target(
        engine,
        migration.id,
        target.configuration_id,
        target.configuration_json,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
    )
    assert resolved.target_configuration_id == target.configuration_id
    assert resolved.frozen_target_configuration_json == target.configuration_json

    replacement = _insert_target_configuration(engine, "b" * 64)
    with pytest.raises(InvalidMigrationTargetIdentity, match="already been resolved"):
        resolve_embedding_migration_target(
            engine,
            migration.id,
            replacement.configuration_id,
            replacement.configuration_json,
            expected_lease_owner="test-worker",
            expected_fencing_token=lease.fencing_token,
        )

    current = get_embedding_migration(engine, migration.id)
    assert current.target_configuration_id == target.configuration_id
    assert current.frozen_target_configuration_json == target.configuration_json

    with pytest.raises(IntegrityError):
        with Session(engine) as session, session.begin():
            session.execute(
                text(
                    "UPDATE embedding_configurations SET model_digest = 'changed' "
                    "WHERE configuration_id = :target_id"
                ),
                {"target_id": target.configuration_id},
            )
    with Session(engine) as session, session.begin():
        row = session.get(EmbeddingConfiguration, target.configuration_id)
        assert row is not None
        row.lifecycle_state = "failed"


def test_target_registry_mismatch_rolls_back_resolution(engine):
    migration = _migration(engine)
    lease = _migration_lease(engine, migration.id)
    registered = _insert_target_configuration(engine)
    different = create_embedding_configuration(
        "target-model",
        "b" * 64,
        3,
        prefix_strategy="none_v1",
    )

    with pytest.raises(InvalidMigrationTargetIdentity, match="does not match"):
        resolve_embedding_migration_target(
            engine,
            migration.id,
            registered.configuration_id,
            different.configuration_json,
            expected_lease_owner="test-worker",
            expected_fencing_token=lease.fencing_token,
        )

    current = get_embedding_migration(engine, migration.id)
    assert current.target_configuration_id is None
    assert current.frozen_target_configuration_json is None


def test_requested_target_model_must_match_registered_model(engine):
    _insert_configuration(engine, "source-config")
    _set_active_configuration(engine, "source-config")
    migration = create_embedding_migration(engine, "requested-model")
    lease = _migration_lease(engine, migration.id)
    target = _insert_target_configuration(engine, model_name="different-model")

    with pytest.raises(InvalidMigrationTargetIdentity, match="requested target model"):
        resolve_embedding_migration_target(
            engine,
            migration.id,
            target.configuration_id,
            target.configuration_json,
            expected_lease_owner="test-worker",
            expected_fencing_token=lease.fencing_token,
        )

    current = get_embedding_migration(engine, migration.id)
    assert current.target_configuration_id is None
    assert current.frozen_target_configuration_json is None


def test_requested_target_model_resolves_to_matching_registry_model(engine):
    migration = _migration(engine)
    lease = _migration_lease(engine, migration.id)
    target = _insert_target_configuration(engine)

    resolved = resolve_embedding_migration_target(
        engine,
        migration.id,
        target.configuration_id,
        target.configuration_json,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
    )

    assert resolved.target_configuration_id == target.configuration_id
    assert resolved.frozen_target_configuration_json == target.configuration_json


def test_target_configuration_foreign_key_is_enforced(engine):
    migration = _migration(engine)
    lease = _migration_lease(engine, migration.id)
    target = create_embedding_configuration(
        "target-model",
        "a" * 64,
        3,
        prefix_strategy="none_v1",
    )

    with pytest.raises(InvalidMigrationTargetIdentity, match="not registered"):
        resolve_embedding_migration_target(
            engine,
            migration.id,
            target.configuration_id,
            target.configuration_json,
            expected_lease_owner="test-worker",
            expected_fencing_token=lease.fencing_token,
        )

    current = get_embedding_migration(engine, migration.id)
    assert current.target_configuration_id is None
    assert current.frozen_target_configuration_json is None


def test_target_configuration_cannot_equal_source(engine):
    migration = _migration(engine)

    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE embedding_migrations SET target_configuration_id=:source_id, "
                    "frozen_target_configuration_json='{}' WHERE id=:migration_id"
                ),
                {"source_id": migration.source_configuration_id, "migration_id": migration.id},
            )


def test_migration_and_item_foreign_keys_and_unique_work_identities(engine):
    migration = _migration(engine)
    lease = _migration_lease(engine, migration.id)
    first, second = create_embedding_migration_items(
        engine,
        migration.id,
        [
            MigrationItemInput(
                document_id_snapshot="document-not-in-database",
                phase="snapshot",
                document_version=3,
                content_hash="a" * 64,
                snapshot_generation=0,
            ),
            MigrationItemInput(
                document_id_snapshot="document-not-in-database-2",
                phase="snapshot",
                document_version=1,
                content_hash="b" * 64,
                snapshot_generation=0,
            ),
        ],
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
    )
    assert first.document_id_snapshot == "document-not-in-database"
    assert second.document_id_snapshot == "document-not-in-database-2"
    current = get_embedding_migration(engine, migration.id)
    assert (current.snapshot_items_total, current.snapshot_items_done) == (2, 0)

    with pytest.raises(IntegrityError):
        create_embedding_migration_items(
            engine,
            migration.id,
            [
                MigrationItemInput(
                    document_id_snapshot="document-not-in-database",
                    phase="snapshot",
                    document_version=3,
                    content_hash="a" * 64,
                    snapshot_generation=0,
                )
            ],
            expected_lease_owner="test-worker",
            expected_fencing_token=lease.fencing_token,
        )
    current = get_embedding_migration(engine, migration.id)
    assert (current.snapshot_items_total, current.snapshot_items_done) == (2, 0)

    catch_up_items = create_embedding_migration_items(
        engine,
        migration.id,
        [
            MigrationItemInput(
                document_id_snapshot="same-document",
                phase="catch_up",
                event_sequence=12,
            ),
            MigrationItemInput(
                document_id_snapshot="same-document",
                phase="catch_up",
                event_sequence=13,
            ),
        ],
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
    )
    assert [item.event_sequence for item in catch_up_items] == [12, 13]
    with pytest.raises(IntegrityError):
        create_embedding_migration_items(
            engine,
            migration.id,
            [
                MigrationItemInput(
                    document_id_snapshot="different-document",
                    phase="catch_up",
                    event_sequence=12,
                )
            ],
            expected_lease_owner="test-worker",
            expected_fencing_token=lease.fencing_token,
        )
    first_page = list_embedding_migration_items(
        engine,
        migration.id,
        phase="snapshot",
        limit=1,
    )
    second_page = list_embedding_migration_items(
        engine,
        migration.id,
        phase="snapshot",
        after_id=first_page[0].id,
        limit=1,
    )
    assert [item.id for item in first_page + second_page] == sorted([first.id, second.id])

    with pytest.raises(IntegrityError):
        create_embedding_migration_items(
            engine,
            migration.id,
            [MigrationItemInput(document_id_snapshot="orphan", phase="catch_up")],
            expected_lease_owner="test-worker",
            expected_fencing_token=lease.fencing_token,
        )


def test_migration_items_are_restrictively_retained_on_parent_deletion(engine):
    migration = _migration(engine)
    lease = _migration_lease(engine, migration.id)
    item = create_embedding_migration_items(
        engine,
        migration.id,
        [MigrationItemInput(document_id_snapshot="history", phase="catch_up", event_sequence=1)],
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
    )[0]

    with pytest.raises(IntegrityError):
        with Session(engine) as session, session.begin():
            row = session.get(EmbeddingMigration, migration.id)
            assert row is not None
            session.delete(row)

    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text("DELETE FROM embedding_migrations WHERE id=:migration_id"),
                {"migration_id": migration.id},
            )

    assert get_embedding_migration(engine, migration.id) is not None
    assert get_embedding_migration_item(engine, item.id) is not None


def test_snapshot_progress_counts_follow_item_status_and_retry(engine):
    migration = _migration(engine)
    lease = _migration_lease(engine, migration.id)
    items = create_embedding_migration_items(
        engine,
        migration.id,
        [
            MigrationItemInput(
                document_id_snapshot=f"snapshot-{number}",
                phase="snapshot",
                document_version=1,
                content_hash=str(number) * 64,
                snapshot_generation=0,
            )
            for number in (1, 2)
        ],
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
    )
    assert (
        get_embedding_migration(engine, migration.id).snapshot_items_total,
        get_embedding_migration(engine, migration.id).snapshot_items_done,
    ) == (2, 0)

    update_embedding_migration_item(
        engine,
        items[0].id,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
        status="processing",
    )
    update_embedding_migration_item(
        engine,
        items[0].id,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
        status="succeeded",
    )
    update_embedding_migration_item(
        engine,
        items[0].id,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
        status="succeeded",
    )
    assert get_embedding_migration(engine, migration.id).snapshot_items_done == 1

    update_embedding_migration_item(
        engine,
        items[0].id,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
        status="pending",
    )
    assert get_embedding_migration(engine, migration.id).snapshot_items_done == 0
    update_embedding_migration_item(
        engine,
        items[0].id,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
        status="superseded",
    )
    update_embedding_migration_item(
        engine,
        items[1].id,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
        status="failed",
    )
    assert (
        get_embedding_migration(engine, migration.id).snapshot_items_total,
        get_embedding_migration(engine, migration.id).snapshot_items_done,
    ) == (2, 1)

    update_embedding_migration_item(
        engine,
        items[1].id,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
        status="pending",
    )
    update_embedding_migration_item(
        engine,
        items[1].id,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
        status="succeeded",
    )
    assert (
        get_embedding_migration(engine, migration.id).snapshot_items_total,
        get_embedding_migration(engine, migration.id).snapshot_items_done,
    ) == (2, 2)


def test_migration_cannot_complete_while_snapshot_items_are_pending(engine):
    migration = _migration(engine)
    lease = _migration_lease(engine, migration.id)
    item = create_embedding_migration_items(
        engine,
        migration.id,
        [
            MigrationItemInput(
                document_id_snapshot="pending-snapshot",
                phase="snapshot",
                document_version=1,
                content_hash="c" * 64,
                snapshot_generation=0,
            )
        ],
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
    )[0]
    for state in (
        "preparing",
        "snapshotting",
        "snapshot_indexing",
        "catching_up",
        "verifying",
        "switching",
    ):
        persist_embedding_migration_progress(
            engine,
            migration.id,
            expected_lease_owner="test-worker",
            expected_fencing_token=lease.fencing_token,
            state=state,
            snapshot_complete=True,
        )
    with pytest.raises(IntegrityError, match="migration cannot complete"):
        persist_embedding_migration_progress(
            engine,
            migration.id,
            expected_lease_owner="test-worker",
            expected_fencing_token=lease.fencing_token,
            state="completed",
        )
    assert get_embedding_migration(engine, migration.id).state == "switching"
    assert (
        get_embedding_migration(engine, migration.id).snapshot_items_total,
        get_embedding_migration(engine, migration.id).snapshot_items_done,
    ) == (1, 0)

    update_embedding_migration_item(
        engine,
        item.id,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
        status="succeeded",
    )
    completed = persist_embedding_migration_progress(
        engine,
        migration.id,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
        state="completed",
    )
    assert completed.snapshot_items_done == completed.snapshot_items_total == 1
    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text("UPDATE embedding_migration_items SET status='pending' WHERE id=:item_id"),
                {"item_id": item.id},
            )
    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text("DELETE FROM embedding_migration_items WHERE id=:item_id"),
                {"item_id": item.id},
            )


def test_new_snapshot_generation_starts_incomplete_and_recounts_items(engine):
    migration = _migration(engine)
    lease = _migration_lease(engine, migration.id)
    create_embedding_migration_items(
        engine,
        migration.id,
        [
            MigrationItemInput(
                document_id_snapshot="old-generation",
                phase="snapshot",
                document_version=1,
                content_hash="e" * 64,
                snapshot_generation=0,
            )
        ],
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
    )
    persist_embedding_migration_progress(
        engine,
        migration.id,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
        snapshot_complete=True,
    )

    with pytest.raises(IntegrityError, match="new snapshot generation must start incomplete"):
        persist_embedding_migration_progress(
            engine,
            migration.id,
            expected_lease_owner="test-worker",
            expected_fencing_token=lease.fencing_token,
            snapshot_generation=1,
        )

    reset = persist_embedding_migration_progress(
        engine,
        migration.id,
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
        snapshot_generation=1,
        snapshot_high_water_sequence=None,
        snapshot_complete=False,
    )
    assert reset.snapshot_generation == 1
    assert not reset.snapshot_complete
    assert (reset.snapshot_items_total, reset.snapshot_items_done) == (0, 0)
    create_embedding_migration_items(
        engine,
        migration.id,
        [
            MigrationItemInput(
                document_id_snapshot="new-generation",
                phase="snapshot",
                document_version=1,
                content_hash="f" * 64,
                snapshot_generation=1,
            )
        ],
        expected_lease_owner="test-worker",
        expected_fencing_token=lease.fencing_token,
    )
    current = get_embedding_migration(engine, migration.id)
    assert (current.snapshot_items_total, current.snapshot_items_done) == (1, 0)


def test_document_change_journal_sequences_and_keyset_pagination(engine):
    first = _insert_change_event(
        engine,
        "document-1",
        "upsert",
        document_version=1,
        content_hash="a" * 64,
    )
    second = _insert_change_event(
        engine,
        "document-2",
        "delete",
    )
    third = _insert_change_event(
        engine,
        "document-1",
        "metadata_refresh",
        document_version=2,
        content_hash="b" * 64,
    )

    assert (first.sequence, second.sequence, third.sequence) == (1, 2, 3)
    assert document_change_event_high_water(engine) == 3
    assert earliest_document_change_event_sequence(engine) == 1
    assert list_document_change_events(engine, after_sequence=1, through_sequence=3, limit=1) == [
        second
    ]
    assert list_document_change_events(engine, after_sequence=2, through_sequence=3, limit=10) == [
        third
    ]
    assert list_document_change_events(engine, after_sequence=0, through_sequence=2, limit=1) == [
        first
    ]
    assert list_document_change_events(engine, after_sequence=2, through_sequence=2, limit=1) == []

    with pytest.raises(IntegrityError):
        _insert_change_event(engine, "document-3", "invalid_kind")
    with pytest.raises(IntegrityError):
        with Session(engine) as session, session.begin():
            session.execute(
                text(
                    "UPDATE document_change_events SET content_hash = 'changed' WHERE sequence = 1"
                )
            )

    with Session(engine) as session, session.begin():
        session.execute(text("DELETE FROM document_change_events WHERE sequence = 3"))
    fourth = _insert_change_event(engine, "document-4", "upsert")
    assert fourth.sequence == 4
    assert document_change_event_high_water(engine) == 4


def test_journal_pagination_supports_sparse_sequences_and_stops_at_high_water(engine):
    first = _insert_change_event(engine, "document-1", "upsert")
    _insert_change_event(engine, "document-2", "upsert")
    third = _insert_change_event(engine, "document-3", "upsert")
    assert list_document_change_events(engine, after_sequence=0, through_sequence=2, limit=1) == [
        first
    ]
    assert (
        list_document_change_events(engine, after_sequence=1, through_sequence=2, limit=1)[
            0
        ].sequence
        == 2
    )
    assert list_document_change_events(engine, after_sequence=2, through_sequence=2, limit=10) == []
    assert list_document_change_events(engine, after_sequence=2, through_sequence=3, limit=1) == [
        third
    ]

    with Session(engine) as session, session.begin():
        session.execute(text("DELETE FROM document_change_events WHERE sequence = 2"))
    assert list_document_change_events(engine, after_sequence=1, through_sequence=3, limit=2) == [
        third
    ]


def test_migration_lease_renewal_release_and_fencing(engine):
    migration = _migration(engine)
    now = datetime(2030, 1, 1, tzinfo=UTC)
    claimed = acquire_embedding_migration_lease(
        engine,
        migration.id,
        "worker-a",
        lease_seconds=10,
        now=now,
    )
    assert claimed is not None
    assert claimed.fencing_token == 1
    assert claimed.last_heartbeat_at == now
    assert validate_embedding_migration_fencing_token(
        engine, migration.id, "worker-a", claimed.fencing_token, now=now
    )
    assert (
        acquire_embedding_migration_lease(
            engine,
            migration.id,
            "worker-b",
            lease_seconds=10,
            now=now + timedelta(seconds=2),
        )
        is None
    )

    renewed = renew_embedding_migration_lease(
        engine,
        migration.id,
        "worker-a",
        claimed.fencing_token,
        lease_seconds=20,
        now=now + timedelta(seconds=5),
    )
    assert renewed.lease_expires_at == now + timedelta(seconds=25)
    assert renewed.last_heartbeat_at == now + timedelta(seconds=5)
    released = release_embedding_migration_lease(
        engine,
        migration.id,
        "worker-a",
        claimed.fencing_token,
        now=now + timedelta(seconds=6),
    )
    assert released.lease_owner is None
    assert not validate_embedding_migration_fencing_token(
        engine, migration.id, "worker-a", claimed.fencing_token, now=now + timedelta(seconds=6)
    )
    with pytest.raises(MigrationLeaseLost):
        renew_embedding_migration_lease(
            engine,
            migration.id,
            "worker-a",
            claimed.fencing_token,
            lease_seconds=10,
            now=now + timedelta(seconds=7),
        )
    replacement = acquire_embedding_migration_lease(
        engine,
        migration.id,
        "worker-b",
        lease_seconds=10,
        now=now + timedelta(seconds=8),
    )
    assert replacement is not None
    assert replacement.fencing_token == claimed.fencing_token + 1
    assert not validate_embedding_migration_fencing_token(
        engine,
        migration.id,
        "worker-a",
        claimed.fencing_token,
        now=now + timedelta(seconds=8),
    )


def test_migration_lease_acquisition_samples_time_after_writer_wait(engine, monkeypatch):
    migration = _migration(engine)
    clock = [datetime(2030, 1, 1, tzinfo=UTC) + timedelta(milliseconds=500)]
    monkeypatch.setattr(migration_persistence, "utc_now", lambda: clock[0])

    lease, error = _run_waiting_for_writer(
        engine,
        clock,
        lambda: acquire_embedding_migration_lease(engine, migration.id, "worker", lease_seconds=1),
    )

    assert error is None
    assert lease is not None
    assert lease.lease_expires_at > clock[0]


def test_progress_update_rechecks_expiry_after_writer_wait(engine, monkeypatch):
    migration = _migration(engine)
    start = datetime(2030, 1, 1, tzinfo=UTC)
    lease = acquire_embedding_migration_lease(
        engine, migration.id, "worker", lease_seconds=1, now=start
    )
    assert lease is not None
    clock = [start + timedelta(milliseconds=500)]
    monkeypatch.setattr(migration_persistence, "utc_now", lambda: clock[0])

    result, error = _run_waiting_for_writer(
        engine,
        clock,
        lambda: persist_embedding_migration_progress(
            engine,
            migration.id,
            expected_lease_owner="worker",
            expected_fencing_token=lease.fencing_token,
            state="preparing",
        ),
    )

    assert result is None
    assert isinstance(error, MigrationLeaseLost)
    assert get_embedding_migration(engine, migration.id).state == "queued"


def test_migration_lease_renewal_rechecks_expiry_after_writer_wait(engine, monkeypatch):
    migration = _migration(engine)
    start = datetime(2030, 1, 1, tzinfo=UTC)
    lease = acquire_embedding_migration_lease(
        engine, migration.id, "worker", lease_seconds=1, now=start
    )
    assert lease is not None
    clock = [start + timedelta(milliseconds=500)]
    monkeypatch.setattr(migration_persistence, "utc_now", lambda: clock[0])

    result, error = _run_waiting_for_writer(
        engine,
        clock,
        lambda: renew_embedding_migration_lease(
            engine, migration.id, "worker", lease.fencing_token, lease_seconds=10
        ),
    )

    assert result is None
    assert isinstance(error, MigrationLeaseLost)
    assert get_embedding_migration(engine, migration.id).lease_expires_at == lease.lease_expires_at


def test_vector_claim_acquisition_samples_time_after_writer_wait(engine, monkeypatch):
    clock = [datetime(2030, 1, 1, tzinfo=UTC) + timedelta(milliseconds=500)]
    monkeypatch.setattr(migration_persistence, "utc_now", lambda: clock[0])

    claim, error = _run_waiting_for_writer(
        engine,
        clock,
        lambda: acquire_vector_work_claim(
            engine,
            "waited-document",
            VectorWorkOwnerKind.MIGRATION,
            "migration-id",
            lease_seconds=1,
        ),
    )

    assert error is None
    assert claim is not None
    assert claim.lease_expires_at > clock[0]


def test_vector_claim_renewal_rechecks_expiry_after_writer_wait(engine, monkeypatch):
    start = datetime(2030, 1, 1, tzinfo=UTC)
    claim = acquire_vector_work_claim(
        engine,
        "renewed-document",
        VectorWorkOwnerKind.MIGRATION,
        "migration-id",
        lease_seconds=1,
        now=start,
    )
    assert claim is not None
    clock = [start + timedelta(milliseconds=500)]
    monkeypatch.setattr(migration_persistence, "utc_now", lambda: clock[0])

    result, error = _run_waiting_for_writer(
        engine,
        clock,
        lambda: renew_vector_work_claim(
            engine,
            "renewed-document",
            VectorWorkOwnerKind.MIGRATION,
            "migration-id",
            claim.fencing_token,
            lease_seconds=10,
        ),
    )

    assert result is None
    assert isinstance(error, VectorWorkClaimLost)
    renewed_claim = get_vector_work_claim(engine, "renewed-document")
    assert renewed_claim.lease_expires_at == claim.lease_expires_at


def test_vector_in_flight_transition_rechecks_expiry_after_writer_wait(engine, monkeypatch):
    start = datetime(2030, 1, 1, tzinfo=UTC)
    claim = acquire_vector_work_claim(
        engine,
        "in-flight-document",
        VectorWorkOwnerKind.MIGRATION,
        "migration-id",
        lease_seconds=1,
        now=start,
    )
    assert claim is not None
    clock = [start + timedelta(milliseconds=500)]
    monkeypatch.setattr(migration_persistence, "utc_now", lambda: clock[0])

    result, error = _run_waiting_for_writer(
        engine,
        clock,
        lambda: mark_vector_work_in_flight(
            engine,
            "in-flight-document",
            VectorWorkOwnerKind.MIGRATION,
            "migration-id",
            claim.fencing_token,
            VectorWorkOperationKind.UPSERT,
        ),
    )

    assert result is None
    assert isinstance(error, VectorWorkClaimLost)
    assert get_vector_work_claim(engine, "in-flight-document").operation_state == "idle"


def test_migration_progress_rejects_direct_cursor_changes_and_stale_fencing_tokens(engine):
    migration = _migration(engine)
    lease = acquire_embedding_migration_lease(
        engine,
        migration.id,
        "worker",
        lease_seconds=60,
    )
    assert lease is not None
    item = create_embedding_migration_items(
        engine,
        migration.id,
        [
            MigrationItemInput(
                document_id_snapshot="document",
                phase="snapshot",
                document_version=1,
                content_hash="c" * 64,
                snapshot_generation=0,
            )
        ],
        expected_lease_owner="worker",
        expected_fencing_token=lease.fencing_token,
    )[0]
    persist_embedding_migration_progress(
        engine,
        migration.id,
        expected_lease_owner="worker",
        expected_fencing_token=lease.fencing_token,
        state=EmbeddingMigrationState.PREPARING.value,
        attempt_count=7,
    )
    with pytest.raises(ValueError, match="Unsupported migration fields"):
        persist_embedding_migration_progress(
            engine,
            migration.id,
            expected_lease_owner="worker",
            expected_fencing_token=lease.fencing_token,
            applied_sequence=7,
        )
    with pytest.raises(ValueError, match="Unsupported migration fields"):
        persist_embedding_migration_progress(
            engine,
            migration.id,
            expected_lease_owner="worker",
            expected_fencing_token=lease.fencing_token,
            catch_up_high_water_sequence=7,
        )
    update_embedding_migration_item(
        engine,
        item.id,
        expected_lease_owner="worker",
        expected_fencing_token=lease.fencing_token,
        status="processing",
    )
    release_embedding_migration_lease(
        engine,
        migration.id,
        "worker",
        lease.fencing_token,
    )

    with pytest.raises(MigrationLeaseLost):
        persist_embedding_migration_progress(
            engine,
            migration.id,
            expected_lease_owner="worker",
            expected_fencing_token=lease.fencing_token,
            attempt_count=8,
        )
    with pytest.raises(MigrationLeaseLost):
        update_embedding_migration_item(
            engine,
            item.id,
            expected_lease_owner="worker",
            expected_fencing_token=lease.fencing_token,
            status="succeeded",
        )
    persisted = get_embedding_migration(engine, migration.id)
    assert persisted.applied_sequence == 0
    assert persisted.attempt_count == 7


def test_migration_fencing_token_is_database_monotonic(engine):
    migration = _migration(engine)
    first = acquire_embedding_migration_lease(engine, migration.id, "same-worker", lease_seconds=60)
    assert first is not None
    release_embedding_migration_lease(engine, migration.id, "same-worker", first.fencing_token)

    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text("DELETE FROM embedding_migrations WHERE id=:id"),
                {"id": migration.id},
            )
    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT OR REPLACE INTO embedding_migrations "
                    "(id, source_configuration_id, requested_target_model_name, state, "
                    "snapshot_generation, snapshot_complete, snapshot_items_total, "
                    "snapshot_items_done, applied_sequence, fencing_token, attempt_count, "
                    "reset_attempts_count, reset_attempts_requested, created_at, updated_at) "
                    "VALUES (:id, :source_id, 'replacement', 'queued', 0, 0, 0, 0, 0, "
                    "0, 0, 0, 0, '2030-01-01T00:00:00+00:00', "
                    "'2030-01-01T00:00:00+00:00')"
                ),
                {"id": migration.id, "source_id": migration.source_configuration_id},
            )
    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text("UPDATE embedding_migrations SET fencing_token=0 WHERE id=:id"),
                {"id": migration.id},
            )
    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE embedding_migrations SET lease_owner='same-worker', "
                    "lease_expires_at='2026-01-01T00:01:00+00:00' WHERE id=:id"
                ),
                {"id": migration.id},
            )

    second = acquire_embedding_migration_lease(
        engine, migration.id, "same-worker", lease_seconds=60
    )
    assert second is not None
    assert second.fencing_token > first.fencing_token
    with pytest.raises(MigrationLeaseLost):
        renew_embedding_migration_lease(
            engine,
            migration.id,
            "same-worker",
            first.fencing_token,
            lease_seconds=60,
        )
    with pytest.raises(MigrationLeaseLost):
        release_embedding_migration_lease(engine, migration.id, "same-worker", first.fencing_token)
    with pytest.raises(MigrationLeaseLost):
        persist_embedding_migration_progress(
            engine,
            migration.id,
            expected_lease_owner="same-worker",
            expected_fencing_token=first.fencing_token,
            attempt_count=1,
        )


def test_sqlite_rejects_expired_migration_lease_extension_without_new_token(engine):
    migration = _migration(engine)
    expired_at = datetime(2020, 1, 1, tzinfo=UTC)
    lease = acquire_embedding_migration_lease(
        engine, migration.id, "same-worker", lease_seconds=60, now=expired_at
    )
    assert lease is not None

    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE embedding_migrations SET lease_expires_at="
                    "'2099-01-01T00:00:00+00:00' WHERE id=:id"
                ),
                {"id": migration.id},
            )


def test_vector_claim_fencing_token_is_database_monotonic(engine):
    first = acquire_vector_work_claim(
        engine,
        "fenced-document",
        VectorWorkOwnerKind.MIGRATION,
        "same-migration",
        lease_seconds=60,
    )
    assert first is not None
    release_vector_work_claim(
        engine,
        "fenced-document",
        VectorWorkOwnerKind.MIGRATION,
        "same-migration",
        first.fencing_token,
    )

    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text(
                    "DELETE FROM document_vector_work_claims "
                    "WHERE document_id_snapshot='fenced-document'"
                )
            )
    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT OR REPLACE INTO document_vector_work_claims "
                    "(document_id_snapshot, owner_kind, owner_id, fencing_token, "
                    "lease_expires_at, operation_state, created_at, updated_at) "
                    "VALUES ('fenced-document', 'migration', 'same-migration', 1, "
                    "'2099-01-01T00:01:00+00:00', 'idle', "
                    "'2030-01-01T00:00:00+00:00', '2030-01-01T00:00:00+00:00')"
                )
            )
    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE document_vector_work_claims SET fencing_token=0 "
                    "WHERE document_id_snapshot='fenced-document'"
                )
            )
    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE document_vector_work_claims SET owner_kind='migration', "
                    "owner_id='same-migration', lease_expires_at='2026-01-01T00:01:00+00:00' "
                    "WHERE document_id_snapshot='fenced-document'"
                )
            )

    second = acquire_vector_work_claim(
        engine,
        "fenced-document",
        VectorWorkOwnerKind.MIGRATION,
        "same-migration",
        lease_seconds=60,
    )
    assert second is not None
    assert second.fencing_token > first.fencing_token
    assert not validate_vector_work_fencing_token(
        engine,
        "fenced-document",
        VectorWorkOwnerKind.MIGRATION,
        "same-migration",
        first.fencing_token,
    )
    with pytest.raises(VectorWorkClaimLost):
        renew_vector_work_claim(
            engine,
            "fenced-document",
            VectorWorkOwnerKind.MIGRATION,
            "same-migration",
            first.fencing_token,
            lease_seconds=60,
        )
    with pytest.raises(VectorWorkClaimLost):
        release_vector_work_claim(
            engine,
            "fenced-document",
            VectorWorkOwnerKind.MIGRATION,
            "same-migration",
            first.fencing_token,
        )
    with pytest.raises(VectorWorkClaimLost):
        mark_vector_work_in_flight(
            engine,
            "fenced-document",
            VectorWorkOwnerKind.MIGRATION,
            "same-migration",
            first.fencing_token,
            VectorWorkOperationKind.UPSERT,
        )


def test_sqlite_rejects_expired_vector_claim_extension_without_new_token(engine):
    expired_at = datetime(2020, 1, 1, tzinfo=UTC)
    claim = acquire_vector_work_claim(
        engine,
        "expired-claim",
        VectorWorkOwnerKind.MIGRATION,
        "same-migration",
        lease_seconds=60,
        now=expired_at,
    )
    assert claim is not None

    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE document_vector_work_claims SET lease_expires_at="
                    "'2099-01-01T00:00:00+00:00' WHERE document_id_snapshot='expired-claim'"
                )
            )


def test_shared_vector_claim_lifecycle_uncertainty_and_fencing(engine):
    now = datetime(2030, 1, 1, tzinfo=UTC)
    first = acquire_vector_work_claim(
        engine,
        "document-id",
        VectorWorkOwnerKind.MIGRATION,
        "migration-id",
        lease_seconds=10,
        now=now,
    )
    assert first is not None
    assert first.fencing_token == 1
    assert get_vector_work_claim(engine, "document-id") == first
    assert (
        acquire_vector_work_claim(
            engine,
            "document-id",
            VectorWorkOwnerKind.OUTBOX,
            "outbox-id",
            lease_seconds=10,
            now=now + timedelta(seconds=1),
        )
        is None
    )

    renewed = renew_vector_work_claim(
        engine,
        "document-id",
        VectorWorkOwnerKind.MIGRATION,
        "migration-id",
        first.fencing_token,
        lease_seconds=20,
        now=now + timedelta(seconds=2),
    )
    assert renewed.lease_expires_at == now + timedelta(seconds=22)
    assert validate_vector_work_fencing_token(
        engine,
        "document-id",
        VectorWorkOwnerKind.MIGRATION,
        "migration-id",
        first.fencing_token,
        now=now + timedelta(seconds=3),
    )

    mark_vector_work_in_flight(
        engine,
        "document-id",
        VectorWorkOwnerKind.MIGRATION,
        "migration-id",
        first.fencing_token,
        VectorWorkOperationKind.UPSERT,
        now=now + timedelta(seconds=4),
    )
    with pytest.raises(VectorWorkClaimUncertain):
        acquire_vector_work_claim(
            engine,
            "document-id",
            VectorWorkOwnerKind.OUTBOX,
            "outbox-id",
            lease_seconds=10,
            now=now + timedelta(seconds=23),
        )
    assert not validate_vector_work_fencing_token(
        engine,
        "document-id",
        VectorWorkOwnerKind.MIGRATION,
        "migration-id",
        first.fencing_token,
        now=now + timedelta(seconds=23),
    )
    with pytest.raises(VectorWorkClaimLost):
        release_vector_work_claim(
            engine,
            "document-id",
            VectorWorkOwnerKind.MIGRATION,
            "migration-id",
            first.fencing_token,
        )

    resolved = resolve_uncertain_vector_work_claim(
        engine,
        "document-id",
        VectorWorkOwnerKind.MIGRATION,
        "migration-id",
        first.fencing_token,
        now=now + timedelta(seconds=24),
    )
    assert resolved.owner_id is None
    second = acquire_vector_work_claim(
        engine,
        "document-id",
        VectorWorkOwnerKind.OUTBOX,
        "outbox-id",
        lease_seconds=10,
        now=now + timedelta(seconds=25),
    )
    assert second is not None
    assert second.fencing_token == first.fencing_token + 1
    assert not validate_vector_work_fencing_token(
        engine,
        "document-id",
        VectorWorkOwnerKind.MIGRATION,
        "migration-id",
        first.fencing_token,
        now=now + timedelta(seconds=25),
    )


def test_vector_claim_ownership_and_token_consistency_are_database_constraints(engine):
    with pytest.raises(IntegrityError):
        with Session(engine) as session, session.begin():
            session.execute(
                text(
                    "INSERT INTO document_vector_work_claims "
                    "(document_id_snapshot, owner_kind, owner_id, fencing_token, "
                    "lease_expires_at, operation_kind, operation_state, created_at, updated_at) "
                    "VALUES ('invalid-document', 'migration', 'migration-id', 0, "
                    "'2026-01-01T00:00:10+00:00', NULL, 'idle', "
                    "'2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00')"
                )
            )


def test_only_one_concurrent_vector_claim_is_acquired(engine):
    barrier = Barrier(2)

    def acquire(owner_id: str):
        barrier.wait()
        return acquire_vector_work_claim(
            engine,
            "shared-document",
            VectorWorkOwnerKind.MIGRATION,
            owner_id,
            lease_seconds=30,
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(acquire, ("worker-a", "worker-b")))

    assert sum(result is not None for result in results) == 1
    assert sum(result is None for result in results) == 1


def test_only_one_migration_wins_concurrent_creation(engine):
    _insert_configuration(engine, "source-config")
    _set_active_configuration(engine, "source-config")
    barrier = Barrier(2)

    def create(name: str) -> str:
        barrier.wait()
        try:
            create_embedding_migration(engine, name)
        except ActiveMigrationExists:
            return "conflict"
        return "created"

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(create, ("model-a", "model-b")))

    assert sorted(results) == ["conflict", "created"]
    assert get_active_embedding_migration(engine) is not None
