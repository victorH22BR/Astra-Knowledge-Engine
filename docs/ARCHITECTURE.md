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
- SQLAlchemy persistence uses a single transaction for document/chunk deduplication, run completion, and Phase 2B document-change journal events. New and content-updated documents emit `upsert`; unchanged content emits no vector-change event. Ingestion runs execute in background tasks; startup marks abandoned runs interrupted and shutdown cancels active work.
- Alembic applies the baseline schema and Phase 1 tables at startup. Existing Phase 0 SQLite databases are upgraded in place. SQLite connections enable foreign keys, WAL mode, and a busy timeout.
- Qdrant and Ollama availability do not gate startup. Phase 1 does not generate embeddings or write to Qdrant.
- Host paths are mapped to stable container paths in Compose; the backend container never receives or mounts the host's Ollama model directory.
- Published service ports bind to loopback. Qdrant storage uses a bind mount, not a named volume.

## Knowledge indexing (Phase 2A)

- SQLite remains authoritative for documents, chunks, versions, embedding configuration, per-configuration indexing state, run history, and the durable vector-deletion outbox.
- `IndexingManager` pages persisted chunks, calls the existing Ollama service through `/api/embed`, checks model digest through `/api/tags`, and persists vectors in a collection named for the model, dimension, and configuration ID.
- The dedicated Qdrant service uses the official pinned `qdrant-client==1.13.3` with Compose server `qdrant/qdrant:v1.13.4`. Qdrant is derived state; there are no aliases and the active collection pointer is stored in SQLite.
- Collection bootstrap validates the real embedding dimension and collection configuration. Model digest changes do not switch or overwrite the active collection; migration is explicitly deferred to Phase 2B.
- Document deletion writes a durable journal tombstone and vector-cleanup outbox record in the same SQLite transaction. Source deletion similarly records per-document tombstones when documents are deleted, or metadata-refresh events when documents are detached. A background worker retries point cleanup across every registered non-retired Astra collection and does not block database deletion on Qdrant.
- Reconciliation defaults to dry-run and compares Qdrant points against authoritative SQLite document versions. Repair only deletes missing/deleted-document and stale-version points, then marks documents with missing vectors outdated for indexing.
- All blocking SQLite and Qdrant SDK work is dispatched to worker threads; no separate queue or broker is added.

## Embedding migration snapshot and catch-up (Phase 2B Milestones 4–5)

- `MigrationSnapshotWorker` resolves a requested, already-installed Ollama model by its actual digest and embedding dimension, freezes the canonical configuration, registers it as `building`, and creates or validates its dedicated Qdrant collection and payload indexes. It never pulls a model.
- The worker captures a journal high-water sequence and eligible document IDs/versions/hashes from one explicit SQLite read transaction. It persists bounded pages into generation-scoped migration items; progress counters are maintained by database guards.
- Snapshot indexing uses the shared Phase 2A inference semaphore and chunk-batch primitive with an explicit target configuration. Before each target upsert, a short SQLite writer transaction checks the observed document identity and watermark while atomically acquiring the shared in-flight vector claim. Deletion cleanup uses the same claim, defers on active/uncertain operations, and only checkpoints the outbox after all registered non-retired collections confirm deletion. Qdrant writes verify payload/version identity and persisted vector values with `1e-6` absolute/relative tolerance: the current canonical cosine contract compares normalized vectors, while dot/Euclidean comparison uses stored float32 values.
- The target collection remains distinct and `building`; `IndexingControl.active_configuration_id` and the old collection are untouched. A changed or deleted document is marked superseded instead of being reported as indexed at its old snapshot version.
- `run_catch_up` consumes journal rows after the snapshot's high-water in bounded, ordered pages, using sparse sequence values as cursors rather than assuming contiguous IDs. Each discovered event has a durable migration item. Replay reloads current SQLite state for every event; it does not apply stale event payloads. Upserts and deletes use the frozen target configuration and the same per-document fenced claim used by snapshot work and deletion cleanup. Metadata refreshes reuse same-configuration vectors when possible.
- The durable `applied_sequence` advances in the same SQLite transaction that marks the corresponding event item terminal, and only in actual journal order. The persisted catch-up high-water bounds a pass; after it is consumed, the worker captures a newer boundary if events arrived during replay. A crash before checkpoint leaves work retryable, and ambiguous Qdrant mutations leave the shared claim uncertain and block cursor advancement. An additive SQLite trigger prevents pruning events newer than an active or failed/retryable migration's cursor.
- M5 remains in `catching_up` and exposes `applied_sequence` plus `catch_up_high_water_sequence`; equality means it has caught up to its latest observed boundary, not that a final migration-wide verification or cutover occurred. M6 final completeness verification and atomic cutover, migration routes, and frontend controls remain deferred. The old active configuration and collection remain untouched.

## Deferred

Phase 2B M6 final verification and cutover, APIs, and frontend migration controls, plus semantic search, retrieval ranking, RAG, chat, scheduling, accounts, authorization, plugins, and MCP are out of scope. Phase 3 must filter points to documents that still exist and are not deleted, with a matching current `document_version`. See [INGESTION.md](INGESTION.md) for known ingestion limitations and [INDEXING.md](INDEXING.md) for lifecycle and API contracts.
