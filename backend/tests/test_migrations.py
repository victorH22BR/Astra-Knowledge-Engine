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
from app.db.models import Chunk, Document, Source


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
            "alembic_version",
        } <= set(inspect(engine).get_table_names())
        with engine.connect() as connection:
            assert connection.execute(text("PRAGMA foreign_keys")).scalar_one() == 1
            assert connection.execute(text("PRAGMA busy_timeout")).scalar_one() == 10000
            assert connection.execute(text("PRAGMA journal_mode")).scalar_one() == "wal"
            assert (
                connection.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
                == "0002_phase2"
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
                == "0002_phase2"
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
                == "0002_phase2"
            )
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
