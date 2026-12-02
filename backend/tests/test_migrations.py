import sqlite3
from datetime import UTC, datetime

import pytest
from sqlalchemy import inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.db.database import create_database_engine, initialize_database
from app.db.models import Source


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
            "alembic_version",
        } <= set(inspect(engine).get_table_names())
        with engine.connect() as connection:
            assert connection.execute(text("PRAGMA foreign_keys")).scalar_one() == 1
            assert connection.execute(text("PRAGMA busy_timeout")).scalar_one() == 10000
            assert connection.execute(text("PRAGMA journal_mode")).scalar_one() == "wal"
            assert (
                connection.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
                == "0001_phase1"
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
                == "0001_phase1"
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
