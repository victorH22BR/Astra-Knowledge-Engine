import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.db.database import create_database_engine, initialize_database
from app.db.models import (
    Chunk,
    Document,
    DocumentChangeEvent,
    EmbeddingConfiguration,
    IndexingControl,
    IndexingRun,
    Source,
    VectorCleanupOutbox,
)
from app.services.migration_persistence import (
    create_embedding_migration,
)


def test_fresh_database_migrates_idempotently_and_enables_sqlite_pragmas(tmp_path):
    database_path = tmp_path / "fresh.db"
    engine = create_database_engine(f"sqlite:///{database_path}")
    try:
        initialize_database(engine)
        initialize_database(engine)

        assert {
            "schema_version",
            "sources",
            "documents",
            "chunks",
            "ingestion_runs",
            "embedding_configurations",
            "indexing_control",
            "indexing_runs",
            "indexing_run_items",
            "document_index_states",
            "vector_cleanup_outbox",
            "embedding_migrations",
            "embedding_migration_items",
            "document_change_events",
            "document_vector_work_claims",
            "alembic_version",
        } <= set(inspect(engine).get_table_names())
        with engine.connect() as connection:
            assert connection.execute(text("PRAGMA foreign_keys")).scalar_one() == 1
            assert connection.execute(text("PRAGMA busy_timeout")).scalar_one() == 10000
            assert connection.execute(text("PRAGMA journal_mode")).scalar_one() == "wal"
            assert (
                connection.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
                == "0005_phase2b_catch_up"
            )
    finally:
        engine.dispose()


def test_phase_zero_database_upgrades_without_losing_schema_version_data(tmp_path):
    database_path = tmp_path / "phase0.db"
    with sqlite3.connect(database_path) as connection:
        connection.execute(
            "CREATE TABLE schema_version (id INTEGER PRIMARY KEY, version VARCHAR(32) NOT NULL)"
        )
        connection.execute("INSERT INTO schema_version (id, version) VALUES (1, '0.1.0')")

    engine = create_database_engine(f"sqlite:///{database_path}")
    try:
        initialize_database(engine)
        with engine.connect() as connection:
            assert connection.execute(text("SELECT id, version FROM schema_version")).one() == (
                1,
                "0.1.0",
            )
            assert (
                connection.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
                == "0005_phase2b_catch_up"
            )
    finally:
        engine.dispose()


def test_phase_one_database_upgrades_without_losing_documents_and_chunks(tmp_path):
    database_path = tmp_path / "phase1.db"
    engine = create_database_engine(f"sqlite:///{database_path}")
    try:
        config = Config()
        config.set_main_option(
            "script_location", str(Path(__file__).resolve().parents[1] / "migrations")
        )
        config.attributes["connection"] = engine.connect()
        try:
            command.upgrade(config, "0001_phase1")
        finally:
            config.attributes["connection"].close()

        now = datetime(2025, 1, 1, tzinfo=UTC)
        with Session(engine) as session, session.begin():
            document = Document(
                id="document-preserved",
                source_id=None,
                original_url="https://docs.example.com/",
                normalized_url="https://docs.example.com",
                final_url="https://docs.example.com/",
                title="Preserved",
                content="Kept through migration.",
                content_truncated=False,
                category="other",
                retrieved_at=now,
                content_hash="a" * 64,
                status="ready",
                version=1,
                chunk_count=1,
                char_count=23,
                created_at=now,
                updated_at=now,
            )
            session.add(document)
            session.flush()
            session.add(
                Chunk(
                    id="chunk-preserved",
                    document_id=document.id,
                    chunk_index=0,
                    text="Kept through migration.",
                    char_count=23,
                    token_estimate=6,
                    heading_path="",
                    start_offset=0,
                    end_offset=23,
                    content_hash="b" * 64,
                )
            )

        initialize_database(engine)
        with Session(engine) as session:
            preserved = session.get(Document, "document-preserved")
            assert preserved.content == "Kept through migration."
            assert preserved.version == 1
            assert len(preserved.chunks) == 1
            assert preserved.chunks[0].id == "chunk-preserved"
        with engine.connect() as connection:
            assert (
                connection.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
                == "0005_phase2b_catch_up"
            )
    finally:
        engine.dispose()


def test_phase_two_database_upgrades_without_losing_indexing_data(tmp_path):
    database_path = tmp_path / "phase2.db"
    engine = create_database_engine(f"sqlite:///{database_path}")
    try:
        config = Config()
        config.set_main_option(
            "script_location", str(Path(__file__).resolve().parents[1] / "migrations")
        )
        config.attributes["connection"] = engine.connect()
        try:
            command.upgrade(config, "0002_phase2")
        finally:
            config.attributes["connection"].close()

        with Session(engine) as session, session.begin():
            configuration = EmbeddingConfiguration(
                configuration_id="phase2-config",
                collection_name="phase2-collection",
                configuration_json='{"phase":2}',
                model_name="model",
                model_digest="digest",
                vector_dimension=3,
                prefix_strategy="test_v1",
                lifecycle_state="active",
            )
            session.add(configuration)
            session.flush()
            session.add(
                IndexingControl(
                    id="active",
                    active_configuration_id=configuration.configuration_id,
                )
            )
            session.add(
                IndexingRun(
                    id="phase2-run",
                    kind="batch",
                    status="succeeded",
                    configuration_id=configuration.configuration_id,
                    selected_documents=2,
                    generated_chunks=3,
                    reused_chunks=1,
                    skipped_chunks=0,
                    indexed_chunks=3,
                    failed_chunks=0,
                    reset_attempts_requested=False,
                )
            )
            session.add(
                VectorCleanupOutbox(
                    id="phase2-outbox",
                    document_id_snapshot="deleted-document",
                    attempt_count=1,
                    created_at=datetime(2025, 1, 1, tzinfo=UTC),
                    next_attempt_at=datetime(2025, 1, 1, tzinfo=UTC),
                )
            )

        initialize_database(engine)
        with Session(engine) as session:
            assert session.get(IndexingControl, "active").active_configuration_id == "phase2-config"
            run = session.get(IndexingRun, "phase2-run")
            assert (run.selected_documents, run.indexed_chunks, run.status) == (2, 3, "succeeded")
            outbox = session.get(VectorCleanupOutbox, "phase2-outbox")
            assert outbox.document_id_snapshot == "deleted-document"
        with engine.connect() as connection:
            assert (
                connection.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
                == "0005_phase2b_catch_up"
            )
            assert (
                connection.execute(text("SELECT COUNT(*) FROM embedding_migrations")).scalar_one()
                == 0
            )
    finally:
        engine.dispose()


def test_phase_2b_guards_upgrade_preserves_migration_items_and_reconciles_counts(tmp_path):
    database_path = tmp_path / "phase2b-existing.db"
    engine = create_database_engine(f"sqlite:///{database_path}")
    try:
        config = Config()
        config.set_main_option(
            "script_location", str(Path(__file__).resolve().parents[1] / "migrations")
        )
        config.attributes["connection"] = engine.connect()
        try:
            command.upgrade(config, "0003_phase2b_persistence")
        finally:
            config.attributes["connection"].close()

        with Session(engine) as session, session.begin():
            configuration = EmbeddingConfiguration(
                configuration_id="upgrade-source",
                collection_name="upgrade-source-collection",
                configuration_json='{"source":true}',
                model_name="source",
                model_digest="source-digest",
                vector_dimension=3,
                prefix_strategy="test_v1",
                lifecycle_state="active",
            )
            session.add(configuration)
            session.flush()
            session.add(
                IndexingControl(
                    id="active",
                    active_configuration_id=configuration.configuration_id,
                )
            )

        migration_id = "upgrade-migration"
        item_id = "upgrade-item"
        now = datetime.now(UTC).isoformat()
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO embedding_migrations "
                    "(id, source_configuration_id, requested_target_model_name, state, "
                    "snapshot_generation, snapshot_high_water_sequence, snapshot_complete, "
                    "snapshot_items_total, snapshot_items_done, applied_sequence, "
                    "fencing_token, attempt_count, reset_attempts_count, "
                    "reset_attempts_requested, created_at, updated_at) "
                    "VALUES (:id, 'upgrade-source', 'target', 'queued', 0, NULL, 0, "
                    "19, 18, 0, 0, 0, 0, 0, :now, :now)"
                ),
                {"id": migration_id, "now": now},
            )
            connection.execute(
                text(
                    "INSERT INTO embedding_migration_items "
                    "(id, migration_id, document_id_snapshot, document_version, content_hash, "
                    "snapshot_generation, phase, status, attempt_count, created_at, updated_at) "
                    "VALUES (:id, :migration_id, 'upgrade-document', 1, :content_hash, 0, "
                    "'snapshot', 'pending', 0, :now, :now)"
                ),
                {
                    "id": item_id,
                    "migration_id": migration_id,
                    "content_hash": "d" * 64,
                    "now": now,
                },
            )

        initialize_database(engine)
        with engine.connect() as connection:
            assert connection.execute(
                text(
                    "SELECT snapshot_items_total, snapshot_items_done "
                    "FROM embedding_migrations WHERE id=:migration_id"
                ),
                {"migration_id": migration_id},
            ).one() == (1, 0)
            assert (
                connection.execute(
                    text("SELECT id FROM embedding_migration_items WHERE id=:item_id"),
                    {"item_id": item_id},
                ).scalar_one()
                == item_id
            )
            migration_foreign_key = next(
                row
                for row in connection.execute(
                    text("PRAGMA foreign_key_list(embedding_migration_items)")
                ).mappings()
                if row["table"] == "embedding_migrations"
            )
            assert migration_foreign_key["on_delete"] == "RESTRICT"
            assert (
                connection.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
                == "0005_phase2b_catch_up"
            )
        with pytest.raises(IntegrityError):
            with engine.begin() as connection:
                connection.execute(
                    text("DELETE FROM embedding_migrations WHERE id=:migration_id"),
                    {"migration_id": migration_id},
                )
    finally:
        engine.dispose()


def test_phase_2b_catch_up_upgrade_preserves_journal_and_protects_unapplied_events(tmp_path):
    database_path = tmp_path / "phase2b-catch-up.db"
    engine = create_database_engine(f"sqlite:///{database_path}")
    config = Config()
    config.set_main_option(
        "script_location", str(Path(__file__).resolve().parents[1] / "migrations")
    )
    try:
        config.attributes["connection"] = engine.connect()
        try:
            command.upgrade(config, "0004_phase2b_persistence_guards")
        finally:
            config.attributes["connection"].close()

        with Session(engine) as session, session.begin():
            session.add(
                DocumentChangeEvent(
                    document_id_snapshot="preserved-event",
                    event_kind="upsert",
                    document_version=1,
                    content_hash="e" * 64,
                )
            )

        initialize_database(engine)
        with engine.connect() as connection:
            assert (
                connection.execute(
                    text("SELECT document_id_snapshot FROM document_change_events")
                ).scalar_one()
                == "preserved-event"
            )
            assert "catch_up_high_water_sequence" in {
                column["name"] for column in inspect(engine).get_columns("embedding_migrations")
            }

        with Session(engine) as session, session.begin():
            source_config = EmbeddingConfiguration(
                configuration_id="catch-up-source",
                collection_name="catch-up-source-collection",
                configuration_json='{"source":"catch-up"}',
                model_name="source",
                model_digest="source-digest",
                vector_dimension=3,
                prefix_strategy="test_v1",
                lifecycle_state="active",
            )
            session.add(source_config)
            session.flush()
            session.add(
                IndexingControl(
                    id="active",
                    active_configuration_id=source_config.configuration_id,
                )
            )
        migration = create_embedding_migration(engine, "target")
        with pytest.raises(IntegrityError):
            with engine.begin() as connection:
                connection.execute(
                    text(
                        "DELETE FROM document_change_events "
                        "WHERE document_id_snapshot='preserved-event'"
                    )
                )

        config.attributes["connection"] = engine.connect()
        try:
            command.downgrade(config, "0004_phase2b_persistence_guards")
        finally:
            config.attributes["connection"].close()
        with engine.connect() as connection:
            assert (
                connection.execute(text("SELECT COUNT(*) FROM document_change_events")).scalar_one()
                == 1
            )
            assert "catch_up_high_water_sequence" not in {
                column["name"] for column in inspect(engine).get_columns("embedding_migrations")
            }
            assert (
                connection.execute(
                    text(
                        "SELECT COUNT(*) FROM sqlite_master "
                        "WHERE type='trigger' "
                        "AND name='trg_document_change_events_preserve_unapplied'"
                    )
                ).scalar_one()
                == 0
            )
        assert migration.state == "queued"
    finally:
        engine.dispose()


def test_sqlite_foreign_keys_and_utc_timestamps_are_enforced(tmp_path):
    engine = create_database_engine(f"sqlite:///{tmp_path / 'constraints.db'}")
    initialize_database(engine)
    try:
        with engine.connect() as connection, pytest.raises(IntegrityError):
            connection.execute(
                text(
                    "INSERT INTO chunks "
                    "(id, document_id, chunk_index, text, char_count, token_estimate, "
                    "heading_path, start_offset, end_offset, content_hash) "
                    "VALUES ('chunk', 'missing', 0, 'content', 7, 2, '', 0, 7, 'hash')"
                )
            )
            connection.commit()

        now = datetime(2025, 1, 1, tzinfo=UTC)
        with Session(engine) as session:
            session.add(
                Source(
                    name="Example",
                    url="https://example.com",
                    normalized_url="https://example.com",
                    category="other",
                    source_type="web_page",
                    enabled=True,
                    created_at=now,
                    updated_at=now,
                )
            )
            session.commit()
            source = session.query(Source).one()
            assert source.created_at == now
            assert source.created_at.tzinfo == UTC
    finally:
        engine.dispose()
