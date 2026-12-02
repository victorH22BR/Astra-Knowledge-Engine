# Architecture

## Components

- `backend/app/core` loads and validates environment configuration, configures JSON logs, and registers safe error responses.
- `backend/app/db` owns the SQLAlchemy engine and Alembic-managed SQLite schema.
- `backend/app/services/health.py` checks SQLite and external HTTP services independently.
- `backend/app/services` separates URL validation, fetching, extraction, normalization, chunking, transactional persistence, Ollama embedding, and Qdrant indexing.
- `backend/app/api` exposes health, source, ingestion-run, document, chunk, and indexing resources.
- `frontend/src` provides health monitoring, source management, one-time ingestion, document/chunk browsing, and indexing controls.
- Docker Compose runs Qdrant and the backend; the frontend is developed and built independently through Vite.

## Health request flow

1. The dashboard calls `GET /api/health` immediately and then every ten seconds.
2. The API runs SQLite's `SELECT 1` in a worker thread while Qdrant `/readyz` and Ollama `/api/version` are checked concurrently over HTTP.
3. Checks use a short timeout and reduce errors to safe messages; the endpoint returns HTTP 200 with `ok` or `degraded`.
4. The frontend shows service-level state or a clear backend-unreachable state. Polling is cancelled when the page unmounts.

## Knowledge ingestion (Phase 1)

- URL submissions are syntax-validated before acceptance. During execution, DNS answers and every redirect are revalidated; the HTTP transport pins the connection to a validated public IP while preserving hostname-based HTTP and TLS behavior.
- Fetches use async HTTPX, an in-memory streaming size limit, and a global concurrency cap. HTML is parsed with BeautifulSoup and lxml; extraction is isolated from normalization and deterministic structure-aware chunking.
- SQLAlchemy persistence uses a single transaction for document/chunk deduplication and run completion. Ingestion runs execute in background tasks; startup marks abandoned runs interrupted and shutdown cancels active work.
- Alembic applies the baseline schema and Phase 1 tables at startup. Existing Phase 0 SQLite databases are upgraded in place. SQLite connections enable foreign keys, WAL mode, and a busy timeout.
- Qdrant and Ollama availability do not gate startup. Phase 1 does not generate embeddings or write to Qdrant.
- Host paths are mapped to stable container paths in Compose; the backend container never receives or mounts the host's Ollama model directory.
- Published service ports bind to loopback. Qdrant storage uses a bind mount, not a named volume.

## Knowledge indexing (Phase 2A)

- SQLite remains authoritative for documents, chunks, versions, embedding configuration, per-configuration indexing state, run history, and the durable vector-deletion outbox.
- `IndexingManager` pages persisted chunks, calls the existing Ollama service through `/api/embed`, checks model digest through `/api/tags`, and persists vectors in a collection named for the model, dimension, and configuration ID.
- The dedicated Qdrant service uses the official pinned `qdrant-client==1.13.3` with Compose server `qdrant/qdrant:v1.13.4`. Qdrant is derived state; there are no aliases and the active collection pointer is stored in SQLite.
- Collection bootstrap validates the real embedding dimension and collection configuration. Model digest changes do not switch or overwrite the active collection; migration is explicitly deferred to Phase 2B.
- Document deletion writes a durable outbox record in the same SQLite transaction. A background worker retries point cleanup across every registered non-retired Astra collection and does not block database deletion on Qdrant.
- Reconciliation defaults to dry-run and compares Qdrant points against authoritative SQLite document versions. Repair only deletes missing/deleted-document and stale-version points, then marks documents with missing vectors outdated for indexing.
- All blocking SQLite and Qdrant SDK work is dispatched to worker threads; no separate queue or broker is added.

## Deferred

Phase 2B full model migration, semantic search, retrieval ranking, RAG, chat, scheduling, accounts, authorization, plugins, and MCP are out of scope. Phase 3 must filter points to documents that still exist and are not deleted, with a matching current `document_version`. See [INGESTION.md](INGESTION.md) for known ingestion limitations and [INDEXING.md](INDEXING.md) for lifecycle and API contracts.
