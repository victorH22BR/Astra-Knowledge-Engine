import time

import httpx
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.db.models import Chunk, Document, IngestionRun, Source, VectorCleanupOutbox
from app.services.fetcher import URLFetcher


class APIStream(httpx.AsyncByteStream):
    def __init__(self, content: bytes):
        self.content = content

    async def __aiter__(self):
        yield self.content

    async def aclose(self):
        return None


def install_fake_fetcher(
    client, content=b"<html><main><h1>API Guide</h1><p>Plain content.</p></main></html>"
):
    settings = client.app.state.settings

    async def resolver(host):
        return ["8.8.8.8"]

    def transport_factory():
        return httpx.MockTransport(
            lambda request: httpx.Response(
                200,
                headers={"content-type": "text/html; charset=utf-8"},
                stream=APIStream(content),
            )
        )

    client.app.state.ingestion_manager.fetcher = URLFetcher(
        settings,
        resolver=resolver,
        transport_factory=transport_factory,
    )


def wait_for_terminal_run(client, run_id):
    for _ in range(100):
        response = client.get(f"/api/ingestions/{run_id}")
        assert response.status_code == 200
        run = response.json()
        if run["status"] in {"succeeded", "unchanged", "failed"}:
            return run
        time.sleep(0.01)
    raise AssertionError("Ingestion did not reach a terminal state")


def test_source_crud_filters_pagination_and_immutable_url(client):
    first = client.post(
        "/api/sources",
        json={
            "name": "Docs",
            "url": "HTTPS://DOCS.EXAMPLE.COM:443/?utm_source=mail#intro",
            "category": "official_documentation",
        },
    )
    second = client.post(
        "/api/sources",
        json={"name": "Research", "url": "https://research.example.org/paper"},
    )
    assert first.status_code == 201
    assert second.status_code == 201

    duplicate = client.post(
        "/api/sources",
        json={"name": "Duplicate", "url": "https://docs.example.com?fbclid=x"},
    )
    assert duplicate.status_code == 409
    assert duplicate.json()["error"]["code"] == "duplicate_source"

    listing = client.get("/api/sources?category=official_documentation&limit=1&offset=0")
    assert listing.status_code == 200
    assert listing.json()["total"] == 1
    assert len(listing.json()["items"]) == 1
    assert listing.json()["items"][0]["host"] == "docs.example.com"

    updated = client.patch(
        f"/api/sources/{first.json()['id']}",
        json={"name": "Updated Docs", "enabled": False},
    )
    assert updated.status_code == 200
    assert updated.json()["name"] == "Updated Docs"
    assert updated.json()["enabled"] is False

    immutable = client.patch(
        f"/api/sources/{first.json()['id']}",
        json={"url": "https://new.example.com"},
    )
    assert immutable.status_code == 422

    disabled_ingest = client.post(f"/api/sources/{first.json()['id']}/ingest")
    assert disabled_ingest.status_code == 409
    assert disabled_ingest.json()["error"]["code"] == "source_disabled"

    enabled = client.get("/api/sources?enabled=true")
    assert enabled.json()["total"] == 1
    assert client.get("/api/sources?limit=101").status_code == 422


def test_url_validation_errors_are_safe_and_consistent(client):
    response = client.post(
        "/api/ingestions",
        json={"url": "http://169.254.169.254/latest/meta-data"},
    )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "blocked_url"
    assert "169.254.169.254" not in response.text


def test_ingestion_202_persistence_lists_without_content_and_serves_chunks(client):
    install_fake_fetcher(
        client,
        b"""<html><head><title>API Guide</title></head><body><main>
        <h1>API Guide</h1><p>Read the guide carefully.</p>
        <script>window.injected = true;</script>
        </main></body></html>""",
    )
    accepted = client.post(
        "/api/ingestions",
        json={"url": "https://docs.example.com/guide", "category": "technical_articles"},
    )

    assert accepted.status_code == 202
    run = wait_for_terminal_run(client, accepted.json()["id"])
    assert run["status"] == "succeeded"
    assert run["document_id"]

    documents = client.get("/api/documents?category=technical_articles")
    assert documents.status_code == 200
    assert documents.json()["total"] == 1
    summary = documents.json()["items"][0]
    assert "content" not in summary
    assert summary["title"] == "API Guide"

    detail = client.get(f"/api/documents/{run['document_id']}")
    assert detail.status_code == 200
    assert "Read the guide carefully." in detail.json()["content"]
    assert "window.injected" not in detail.json()["content"]

    chunks = client.get(f"/api/documents/{run['document_id']}/chunks")
    assert chunks.status_code == 200
    assert chunks.json()["total"] == 1
    assert chunks.json()["items"][0]["text"] in detail.json()["content"]


def test_source_deletion_preserves_or_removes_its_documents(client):
    install_fake_fetcher(client)
    source_response = client.post(
        "/api/sources",
        json={"name": "Docs", "url": "https://docs.example.com/"},
    )
    source_id = source_response.json()["id"]
    run = client.post(f"/api/sources/{source_id}/ingest")
    assert run.status_code == 202
    result = wait_for_terminal_run(client, run.json()["id"])
    document_id = result["document_id"]

    deleted = client.delete(f"/api/sources/{source_id}")
    assert deleted.status_code == 204
    detached = client.get(f"/api/documents/{document_id}")
    assert detached.status_code == 200
    assert detached.json()["source_id"] is None
    with Session(client.app.state.engine) as session:
        assert session.query(VectorCleanupOutbox).count() == 0

    install_fake_fetcher(
        client,
        b"<html><main><h1>Different Guide</h1><p>Different source content.</p></main></html>",
    )
    second_source = client.post(
        "/api/sources",
        json={"name": "Docs Again", "url": "https://docs.example.net/"},
    )
    second_run = client.post(f"/api/sources/{second_source.json()['id']}/ingest")
    result = wait_for_terminal_run(client, second_run.json()["id"])
    assert result["status"] == "succeeded"
    second_document_id = result["document_id"]
    assert (
        client.delete(
            f"/api/sources/{second_source.json()['id']}?delete_documents=true"
        ).status_code
        == 204
    )
    assert client.get(f"/api/documents/{second_document_id}").status_code == 404
    with Session(client.app.state.engine) as session:
        cleanup = (
            session.query(VectorCleanupOutbox)
            .filter_by(document_id_snapshot=second_document_id)
            .one()
        )
        assert cleanup.processed_at is None


def test_run_conflict_and_active_source_delete_return_existing_run_id(client):
    source_response = client.post(
        "/api/sources",
        json={"name": "Docs", "url": "https://docs.example.com/"},
    )
    source_id = source_response.json()["id"]
    engine = client.app.state.engine
    with Session(engine) as session, session.begin():
        source = session.get(Source, source_id)
        run = IngestionRun(
            source_id=source_id,
            requested_url=source.url,
            url_key=source.normalized_url,
            status="running",
            chunks_created=0,
        )
        session.add(run)
        session.flush()
        run_id = run.id

    conflict = client.post(f"/api/sources/{source_id}/ingest")
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "already_running"
    assert conflict.json()["error"]["existing_run_id"] == run_id

    deletion = client.delete(f"/api/sources/{source_id}")
    assert deletion.status_code == 409
    assert deletion.json()["error"]["existing_run_id"] == run_id

    with Session(engine) as session, session.begin():
        session.delete(session.get(IngestionRun, run_id))


def test_document_delete_cascades_chunks(client):
    install_fake_fetcher(client)
    accepted = client.post("/api/ingestions", json={"url": "https://docs.example.com/guide"})
    run = wait_for_terminal_run(client, accepted.json()["id"])
    document_id = run["document_id"]
    engine = client.app.state.engine

    response = client.delete(f"/api/documents/{document_id}")

    assert response.status_code == 204
    with Session(engine) as session:
        assert session.scalar(select(Document).where(Document.id == document_id)) is None
        assert session.scalar(select(Chunk).where(Chunk.document_id == document_id)) is None
        cleanup = (
            session.query(VectorCleanupOutbox).filter_by(document_id_snapshot=document_id).one()
        )
        assert cleanup.processed_at is None


def test_indexing_api_validates_missing_documents_and_returns_empty_runs(client, monkeypatch):
    missing = client.post("/api/indexing/documents/not-a-document")
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "not_found"

    batch = client.post("/api/indexing/batch")
    assert batch.status_code == 202
    assert batch.json()["selected_documents"] == 0

    retry = client.post("/api/indexing/retry", json={"reset_attempts": False})
    assert retry.status_code == 202
    assert retry.json()["selected_documents"] == 0
    assert client.post("/api/indexing/retry").status_code == 202
    reconcile_calls = []

    async def reconcile(*, dry_run):
        reconcile_calls.append(dry_run)
        return {
            "run_id": "reconcile-run",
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

    monkeypatch.setattr(client.app.state.indexing_manager, "reconcile", reconcile)
    assert client.post("/api/indexing/reconcile").status_code == 200
    assert reconcile_calls == [True]
    assert client.get("/api/indexing/runs/missing-run").status_code == 404
    assert client.post("/api/indexing/retry", json={"unknown": True}).status_code == 422
