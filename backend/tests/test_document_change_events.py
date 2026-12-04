from datetime import UTC, datetime

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

import app.services.ingestion_persistence as ingestion_persistence
import app.services.knowledge as knowledge_service
from app.db.database import create_database_engine, initialize_database
from app.db.models import (
    Document,
    DocumentChangeEvent,
    DocumentChangeEventKind,
    Source,
    VectorCleanupOutbox,
    utc_now,
)
from app.services.chunker import ChunkResult
from app.services.extractor import ExtractedContent
from app.services.fetcher import FetchedPage
from app.services.ingestion_persistence import (
    create_pending_run,
    mark_run_running,
    persist_ingestion_result,
)
from app.services.knowledge import delete_document, delete_source
from app.services.migration_persistence import list_document_change_events


@pytest.fixture
def engine(tmp_path):
    value = create_database_engine(f"sqlite:///{tmp_path / 'document-events.db'}")
    initialize_database(value)
    yield value
    value.dispose()


def _persist_ingestion(
    engine,
    settings,
    *,
    url: str = "https://docs.example.com/page",
    content: str,
    content_hash: str,
):
    run = create_pending_run(engine, settings, url)
    mark_run_running(engine, run.id)
    extracted = ExtractedContent("Guide", None, None, None, content)
    page = FetchedPage(
        requested_url=url,
        final_url=url,
        content_type="text/html",
        charset="utf-8",
        body=b"",
        retrieved_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    chunks = [ChunkResult(0, content, len(content), 1, "", 0, len(content), content_hash)]
    return persist_ingestion_result(
        engine,
        run.id,
        settings,
        page,
        extracted,
        content,
        False,
        chunks,
        content_hash,
        None,
        "other",
    )


def _create_source_with_documents(engine, document_ids: tuple[str, ...]) -> str:
    now = utc_now()
    with Session(engine) as session, session.begin():
        source = Source(
            name="Source",
            url="https://source.example.com/",
            normalized_url="https://source.example.com/",
            category="other",
            source_type="web_page",
            enabled=True,
        )
        session.add(source)
        session.flush()
        for index, document_id in enumerate(document_ids, start=1):
            session.add(
                Document(
                    id=document_id,
                    source_id=source.id,
                    original_url=f"https://source.example.com/{document_id}",
                    normalized_url=f"https://source.example.com/{document_id}",
                    final_url=f"https://source.example.com/{document_id}",
                    title=f"Document {index}",
                    content=f"Body {index}",
                    content_truncated=False,
                    category="other",
                    retrieved_at=now,
                    content_hash=f"{index:x}" * 64,
                    status="ready",
                    version=index,
                    chunk_count=0,
                    char_count=6,
                )
            )
        return source.id


def _events(engine):
    with Session(engine) as session:
        return session.scalars(
            select(DocumentChangeEvent).order_by(DocumentChangeEvent.sequence)
        ).all()


def test_ingestion_records_create_and_content_update_but_not_noop(settings, engine):
    created = _persist_ingestion(engine, settings, content="first content", content_hash="a" * 64)
    created_document_id = created.document_id
    events = _events(engine)
    assert len(events) == 1
    assert (
        events[0].sequence,
        events[0].document_id_snapshot,
        events[0].event_kind,
        events[0].document_version,
        events[0].content_hash,
    ) == (1, created_document_id, "upsert", 1, "a" * 64)

    unchanged = _persist_ingestion(engine, settings, content="first content", content_hash="a" * 64)
    assert unchanged.status == "unchanged"
    assert len(_events(engine)) == 1

    updated = _persist_ingestion(engine, settings, content="updated content", content_hash="b" * 64)
    assert updated.document_id == created_document_id
    events = _events(engine)
    assert len(events) == 2
    assert (
        events[1].sequence,
        events[1].document_id_snapshot,
        events[1].event_kind,
        events[1].document_version,
        events[1].content_hash,
    ) == (2, created_document_id, "upsert", 2, "b" * 64)
    with Session(engine) as session:
        document = session.get(Document, created_document_id)
        assert document.version == events[1].document_version
        assert document.content_hash == events[1].content_hash


def test_failure_after_event_insert_rolls_back_document_and_event(settings, engine, monkeypatch):
    original = ingestion_persistence.record_document_change_event

    def insert_then_fail(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError("injected after event insert")

    monkeypatch.setattr(ingestion_persistence, "record_document_change_event", insert_then_fail)

    with pytest.raises(RuntimeError, match="after event insert"):
        _persist_ingestion(engine, settings, content="new document", content_hash="c" * 64)

    with Session(engine) as session:
        assert session.scalar(select(Document)) is None
        assert session.scalar(select(DocumentChangeEvent)) is None


def test_failure_after_document_update_before_event_rolls_back_both(settings, engine, monkeypatch):
    created = _persist_ingestion(engine, settings, content="original", content_hash="d" * 64)
    original_event_count = len(_events(engine))

    def fail_before_event(*_args, **_kwargs):
        raise RuntimeError("injected after document flush")

    monkeypatch.setattr(ingestion_persistence, "record_document_change_event", fail_before_event)

    with pytest.raises(RuntimeError, match="after document flush"):
        _persist_ingestion(engine, settings, content="changed", content_hash="e" * 64)

    with Session(engine) as session:
        document = session.get(Document, created.document_id)
        assert (document.content, document.version, document.content_hash) == (
            "original",
            1,
            "d" * 64,
        )
        assert len(session.scalars(select(DocumentChangeEvent)).all()) == original_event_count


def test_direct_document_delete_keeps_tombstone_and_outbox(engine):
    document_id = "direct-delete"
    _create_source_with_documents(engine, (document_id,))

    delete_document(engine, document_id)

    with Session(engine) as session:
        assert session.get(Document, document_id) is None
        event = session.scalar(select(DocumentChangeEvent))
        assert (
            event.document_id_snapshot,
            event.event_kind,
            event.document_version,
            event.content_hash,
        ) == (document_id, "delete", 1, "1" * 64)
        cleanup = session.scalar(
            select(VectorCleanupOutbox).where(
                VectorCleanupOutbox.document_id_snapshot == document_id
            )
        )
        assert cleanup is not None
        assert cleanup.processed_at is None


def test_cascading_source_delete_records_ordered_tombstones_and_cleanup(engine):
    document_ids = ("cascade-a", "cascade-b", "cascade-c")
    source_id = _create_source_with_documents(engine, document_ids)

    delete_source(engine, source_id, delete_documents=True)

    with Session(engine) as session:
        assert session.scalars(select(Document)).all() == []
        events = session.scalars(
            select(DocumentChangeEvent).order_by(DocumentChangeEvent.sequence)
        ).all()
        assert [
            (
                event.sequence,
                event.document_id_snapshot,
                event.event_kind,
                event.document_version,
                event.content_hash,
            )
            for event in events
        ] == [
            (1, "cascade-a", "delete", 1, "1" * 64),
            (2, "cascade-b", "delete", 2, "2" * 64),
            (3, "cascade-c", "delete", 3, "3" * 64),
        ]
        cleanups = session.scalars(
            select(VectorCleanupOutbox).order_by(VectorCleanupOutbox.document_id_snapshot)
        ).all()
        assert [row.document_id_snapshot for row in cleanups] == list(document_ids)
        assert all(row.processed_at is None for row in cleanups)


def test_source_delete_failure_rolls_back_events_documents_and_outbox(engine, monkeypatch):
    document_ids = ("rollback-a", "rollback-b")
    source_id = _create_source_with_documents(engine, document_ids)
    original = knowledge_service.record_document_change_event

    def insert_then_fail(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError("injected during source deletion")

    monkeypatch.setattr(knowledge_service, "record_document_change_event", insert_then_fail)

    with pytest.raises(RuntimeError, match="during source deletion"):
        delete_source(engine, source_id, delete_documents=True)

    with Session(engine) as session:
        assert session.get(Source, source_id) is not None
        assert set(session.scalars(select(Document.id)).all()) == set(document_ids)
        assert session.scalar(select(DocumentChangeEvent)) is None
        assert session.scalar(select(VectorCleanupOutbox)) is None


def test_source_detachment_records_metadata_refresh_without_version_change(engine):
    document_ids = ("detach-a", "detach-b")
    source_id = _create_source_with_documents(engine, document_ids)

    delete_source(engine, source_id, delete_documents=False)

    with Session(engine) as session:
        documents = session.scalars(select(Document).order_by(Document.id)).all()
        assert [(doc.id, doc.source_id, doc.version) for doc in documents] == [
            ("detach-a", None, 1),
            ("detach-b", None, 2),
        ]
        events = session.scalars(
            select(DocumentChangeEvent).order_by(DocumentChangeEvent.sequence)
        ).all()
        assert [
            (
                event.sequence,
                event.document_id_snapshot,
                event.event_kind,
                event.document_version,
                event.content_hash,
            )
            for event in events
        ] == [
            (1, "detach-a", "metadata_refresh", 1, "1" * 64),
            (2, "detach-b", "metadata_refresh", 2, "2" * 64),
        ]
        assert session.scalar(select(VectorCleanupOutbox)) is None


def test_event_reader_contract_preserves_sequence_and_high_water(engine):
    _create_source_with_documents(engine, ("unused-a",))
    with Session(engine) as session, session.begin():
        session.add_all(
            [
                DocumentChangeEvent(
                    document_id_snapshot=f"event-{number}",
                    event_kind=DocumentChangeEventKind.UPSERT.value,
                    document_version=number,
                    content_hash=f"{number:x}" * 64,
                )
                for number in range(1, 4)
            ]
        )

    page = list_document_change_events(engine, after_sequence=0, through_sequence=3, limit=2)
    assert [event.sequence for event in page] == [1, 2]
    next_page = list_document_change_events(engine, after_sequence=2, through_sequence=3, limit=2)
    assert [event.sequence for event in next_page] == [3]
    assert list_document_change_events(engine, after_sequence=3, through_sequence=3, limit=2) == []
