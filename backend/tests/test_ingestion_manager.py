import asyncio
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.db.database import create_database_engine, initialize_database
from app.db.models import Chunk, Document, IngestionRun
from app.services.chunker import ChunkResult
from app.services.extractor import ExtractedContent
from app.services.fetcher import FetchedPage, URLFetcher
from app.services.ingestion import IngestionManager
from app.services.ingestion_persistence import (
    ActiveRunExists,
    create_pending_run,
    get_run,
    mark_run_running,
    persist_ingestion_result,
)


class AsyncBody(httpx.AsyncByteStream):
    def __init__(self, value: bytes):
        self.value = value

    async def __aiter__(self):
        yield self.value

    async def aclose(self):
        return None


def build_manager(settings, engine, response, *, clock=None):
    async def resolver(host):
        return ["8.8.8.8"]

    def transport_factory():
        return httpx.MockTransport(response)

    fetcher = URLFetcher(
        settings,
        resolver=resolver,
        transport_factory=transport_factory,
        clock=clock or (lambda: datetime.now(UTC)),
    )
    return IngestionManager(
        engine,
        settings,
        fetcher=fetcher,
        clock=clock or (lambda: datetime.now(UTC)),
    )


def response_with(content: bytes):
    return lambda request: httpx.Response(
        200,
        headers={"content-type": "text/html; charset=utf-8"},
        stream=AsyncBody(content),
    )


async def wait_for_run(engine, run_id):
    for _ in range(200):
        run = await asyncio.to_thread(get_run, engine, run_id)
        if run and run.status in {"succeeded", "unchanged", "failed"}:
            return run
        await asyncio.sleep(0.005)
    raise AssertionError("Ingestion did not reach a terminal state")


@pytest.fixture
def engine(tmp_path):
    value = create_database_engine(f"sqlite:///{tmp_path / 'ingestion.db'}")
    initialize_database(value)
    yield value
    value.dispose()


@pytest.mark.asyncio
async def test_success_unchanged_and_changed_content_versions(settings, engine):
    now = datetime(2025, 1, 1, tzinfo=UTC)
    ticks = iter([now, now + timedelta(hours=1), now + timedelta(hours=2)])

    def clock():
        return next(ticks)

    response_body = {"value": b"<html><main><h1>Guide</h1><p>First version.</p></main></html>"}
    manager = build_manager(
        settings,
        engine,
        lambda request: response_with(response_body["value"])(request),
        clock=clock,
    )

    first = await manager.submit("https://docs.example.com/page?utm_source=first")
    first_run = await wait_for_run(engine, first.id)
    assert first_run.status == "succeeded"

    with Session(engine) as session:
        original = session.get(Document, first_run.document_id)
        first_hash = original.content_hash
        original_updated = original.updated_at
        original_chunks = session.scalars(
            select(Chunk).where(Chunk.document_id == original.id)
        ).all()
        assert original.retrieved_at == now

    unchanged = await manager.submit("https://docs.example.com/page?fbclid=tracking")
    unchanged_run = await wait_for_run(engine, unchanged.id)
    assert unchanged_run.status == "unchanged"
    assert unchanged_run.chunks_created == 0

    with Session(engine) as session:
        unchanged_doc = session.get(Document, first_run.document_id)
        assert unchanged_doc.content_hash == first_hash
        assert unchanged_doc.updated_at == original_updated
        assert unchanged_doc.retrieved_at == now + timedelta(hours=1)
        assert len(session.scalars(select(Chunk)).all()) == len(original_chunks)

    response_body["value"] = (
        b"<html><main><h1>Guide</h1><p>Changed content, now longer.</p></main></html>"
    )
    changed = await manager.submit("https://docs.example.com/page")
    changed_run = await wait_for_run(engine, changed.id)
    assert changed_run.status == "succeeded"
    assert changed_run.previous_content_hash == first_hash

    with Session(engine) as session:
        revised = session.get(Document, first_run.document_id)
        assert revised.version == 2
        assert revised.content_hash != first_hash
        assert "Changed content" in revised.content
        assert revised.chunk_count == session.scalar(
            select(Document.chunk_count).where(Document.id == revised.id)
        )
    await manager.shutdown()


@pytest.mark.asyncio
async def test_different_url_with_same_content_is_reported_as_duplicate(settings, engine):
    content = b"<html><main><h1>Same</h1><p>Shared content.</p></main></html>"
    manager = build_manager(settings, engine, response_with(content))

    first = await manager.submit("https://docs.example.com/one")
    first_run = await wait_for_run(engine, first.id)
    second = await manager.submit("https://docs.example.org/two")
    second_run = await wait_for_run(engine, second.id)

    assert first_run.status == "succeeded"
    assert second_run.status == "unchanged"
    assert second_run.duplicate is True
    assert second_run.document_id == first_run.document_id
    with Session(engine) as session:
        assert len(session.scalars(select(Document)).all()) == 1
    await manager.shutdown()


@pytest.mark.asyncio
async def test_failed_fetch_does_not_change_existing_document(settings, engine):
    content = b"<html><main><h1>Safe</h1><p>Original content.</p></main></html>"
    responses = {"fail": False}

    def handler(request):
        if responses["fail"]:
            raise httpx.ConnectError("private message")
        return response_with(content)(request)

    manager = build_manager(settings, engine, handler)
    first = await manager.submit("https://docs.example.com/")
    first_run = await wait_for_run(engine, first.id)
    responses["fail"] = True
    failed = await manager.submit("https://docs.example.com/")
    failed_run = await wait_for_run(engine, failed.id)

    assert failed_run.status == "failed"
    assert failed_run.error_code == "connect_failed"
    with Session(engine) as session:
        document = session.get(Document, first_run.document_id)
        assert "Original content." in document.content
        assert document.version == 1
        assert len(session.scalars(select(Chunk)).all()) == document.chunk_count
    await manager.shutdown()


@pytest.mark.asyncio
async def test_active_url_conflicts_and_concurrency_cap(settings, engine):
    settings.ingestion_concurrency = 1
    started = asyncio.Event()
    release = asyncio.Event()
    requests = []

    async def handler(request):
        requests.append(request)
        if len(requests) == 1:
            started.set()
            await release.wait()
        content = f"<html><main><p>Content for {request.url.path}.</p></main></html>".encode()
        return response_with(content)(request)

    manager = build_manager(settings, engine, handler)
    first = await manager.submit("https://docs.example.com/one")
    await asyncio.wait_for(started.wait(), timeout=1)
    with pytest.raises(ActiveRunExists) as conflict:
        await manager.submit("https://docs.example.com/one?utm_source=duplicate")
    assert conflict.value.run_id == first.id

    second = await manager.submit("https://docs.example.com/two")
    await asyncio.sleep(0.03)
    assert len(requests) == 1
    release.set()
    first_run, second_run = await asyncio.gather(
        wait_for_run(engine, first.id), wait_for_run(engine, second.id)
    )
    assert first_run.status == second_run.status == "succeeded"
    assert len(requests) == 2
    await manager.shutdown()


@pytest.mark.asyncio
async def test_shutdown_marks_inflight_run_interrupted(settings, engine):
    started = asyncio.Event()
    hold = asyncio.Event()

    async def handler(request):
        started.set()
        await hold.wait()
        return response_with(b"<main>content</main>")(request)

    manager = build_manager(settings, engine, handler)
    run = await manager.submit("https://docs.example.com/hold")
    await asyncio.wait_for(started.wait(), timeout=1)

    await manager.shutdown()

    interrupted = await asyncio.to_thread(get_run, engine, run.id)
    assert interrupted.status == "failed"
    assert interrupted.error_code == "interrupted"


def test_persistence_transaction_rolls_back_document_and_chunks(settings, engine):
    run = create_pending_run(engine, settings, "https://docs.example.com/")
    mark_run_running(engine, run.id)
    page = FetchedPage(
        requested_url="https://docs.example.com/",
        final_url="https://docs.example.com/",
        content_type="text/html",
        charset="utf-8",
        body=b"",
        retrieved_at=datetime(2025, 1, 1, tzinfo=UTC),
    )
    extracted = ExtractedContent("Title", None, None, None, "new content")
    chunks = [
        ChunkResult(0, "new", 3, 1, "", 0, 3, "a" * 64),
        ChunkResult(0, "content", 7, 2, "", 4, 11, "b" * 64),
    ]

    with pytest.raises(IntegrityError):
        persist_ingestion_result(
            engine,
            run.id,
            settings,
            page,
            extracted,
            "new content",
            False,
            chunks,
            "c" * 64,
            None,
            "other",
        )

    with Session(engine) as session:
        document = session.scalar(select(Document))
        assert document is None
        assert session.scalar(select(Chunk)) is None
        assert session.get(IngestionRun, run.id).status == "running"
