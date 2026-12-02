# Phase 2A: Knowledge indexing

## Scope and model roles

Phase 2A indexes the documents and chunks already persisted by Phase 1. It does not fetch URLs, redo ingestion, retrieve/search vectors, rank results, or implement RAG/chat. SQLite is authoritative for documents, chunks, versions, content hashes, deletion, embedding configurations, indexing state, run history, and pending vector deletion. Qdrant contains a recoverable derived index.

The generation model (`OLLAMA_MODEL`, currently defaulted to `qwen3.5:9b`) and embedding model have different jobs. Astra uses the dedicated `ASTRA_EMBEDDING_MODEL` (default `nomic-embed-text`) only for vector generation. Do not select a generation model for embeddings unless its embedding support is explicitly verified. Astra never downloads, updates, or changes models automatically.

Install the configured embedding model manually on the host when needed:

```sh
ollama pull nomic-embed-text
```

Change the command's model name if `ASTRA_EMBEDDING_MODEL` is customized. A missing model returns `embedding_model_missing` and the response includes the corresponding manual command. The model's digest is read from Ollama `/api/tags`; embedding requests use `/api/embed` with `truncate=false`. Over-sized chunks fail as `embedding_input_too_large`; Astra does not silently truncate or change Phase 1 chunk boundaries.

For `nomic-embed-text`, indexing prepends the exact document prefix `search_document: ` to the request only. The prefix is not added to SQLite chunk text or Qdrant's stored source text. A future query embedding in Phase 3 must prepend the exact query prefix `search_query: `; do not assume other embedding models use these prefixes. These prefixes follow the [Ollama model page](https://ollama.com/library/nomic-embed-text) and [Nomic model card](https://huggingface.co/nomic-ai/nomic-embed-text-v1.5).

## Configuration identity and collections

The full configuration identity is SHA-256 over canonical sorted-key JSON containing the normalized model name, Ollama model digest, measured vector dimension, prefix strategy and prefixes, cosine distance, truncation policy, and embedding normalization setting. A digest, dimension, or prefix-strategy change produces a different ID. Dimension comes from a real probe embedding response, not a model-name lookup or hard-coded value; the registry caches the result for that model digest.

Each configuration maps to a deterministic collection such as `astra_knowledge_nomic_embed_text_768_a1b2c3d4`, with the sanitized model identifier, dimension, and first eight configuration-ID hex characters. The full configuration ID is stored in SQLite and each point payload. Vectors are never reused across configuration IDs.

The SQLite registry stores collection name, configuration ID, model/digest, dimension, prefix strategy, creation time, and lifecycle (`active`, `retained`, `building`, `failed`, or `retired`). The active collection pointer is a SQLite foreign key to that registry; Astra does not use Qdrant aliases. The initial run measures the dimension, creates and validates a collection, registers it, then activates it. Existing collections are never silently deleted or recreated. An incompatible collection fails with `qdrant_collection_incompatible`.

The backend pins the official Python SDK to `qdrant-client==1.13.3`, and Compose pins the Qdrant server to `qdrant/qdrant:v1.13.4`. The server is one patch release ahead of the SDK; this is the intentional Phase 2 compatibility pairing and neither pin should be upgraded independently here. Qdrant is only published on loopback.

Point IDs are the chunk UUID when the chunk ID is a valid UUID. Non-UUID chunk IDs map to a deterministic UUIDv5, so replays upsert the same point. Payloads contain document/chunk IDs, source ID when present, document title, normalized URL when present, chunk index, document version, content hash, full configuration ID, embedding model, indexing timestamp, and the original chunk text. Filter fields have Qdrant payload indexes.

## Indexing lifecycle and recovery

Indexing state is per document and embedding configuration: `pending`, `processing`, `indexed`, `failed`, or `outdated`. Each run is persisted with per-document items, timestamps, attempt numbers, chunk counters, stable error codes, and the associated configuration. Documents are paged in bounded batches; the default run concurrency is 1 and the default embedding batch size is 4 chunks.

For every chunk batch, Astra queries the current Qdrant collection for matching content hashes, filtered by the full configuration ID. A reusable point is accepted only when its vector dimension and relevant payload metadata are valid and its stored text hashes to the recorded content hash. Otherwise Ollama generates a vector. Reuse comes from Qdrant itself; no separate SQLite embedding cache is maintained.

For a document update, Astra generates or reuses the current chunks, upserts and verifies the new-version points, then re-reads the authoritative SQLite version and chunk IDs/content hashes. If they changed during work, stale cleanup is skipped and the item is marked outdated. Otherwise, old points for that document and older versions are deleted, then SQLite marks the document indexed with a compare-and-set on version and content hash. A failure before cleanup leaves previous vectors intact; retry is idempotent. Startup marks abandoned processing runs interrupted. Retry or reconciliation can resume the work.

On the first run, Astra bootstraps the active configuration. If the installed model name or digest differs from the active configuration, Astra records the new configuration as outdated, returns `embedding_configuration_changed`, and keeps the previous collection active and unchanged. It does not silently migrate or write to the old collection using a different model. Full model migration is Phase 2B and remains unimplemented.

## Batch indexing and retry

- `POST /api/indexing/documents/{document_id}` requests one document. An already-current indexed document is skipped.
- `POST /api/indexing/batch` selects eligible, non-deleted documents up to `ASTRA_INDEXING_MAX_DOCUMENTS`.
- `POST /api/indexing/retry` retries failed or interrupted document operations that remain under the attempt limit. `reset_attempts=true` explicitly resets the current attempt counter; previous runs remain in the audit history, and the reset choice is recorded on the retry run.
- Batch indexing is for pending/outdated/untracked work. Retry is for recorded failed/interrupted operations. Both return a run ID immediately; inspect progress through the run endpoint.

The default maximum is three indexing attempts per document/configuration. Retry never duplicates an active operation. The reset-attempt option is not authentication or authorization; this phase has no administrative role system.

## Deletion outbox

Document deletion writes a durable vector-cleanup outbox record in the same SQLite transaction as the deletion. Source deletion that preserves its documents does not schedule vector cleanup; deleting a source together with its documents schedules every affected document. SQLite deletion does not depend on Qdrant availability. A background worker retries cleanup after failures and after backend restarts, and pending counts/failures are exposed in status.

Cleanup visits every registered non-retired Astra collection, including active, retained, building, and failed collections, and filters only by the deleted document ID. It never deletes unrelated collections or other documents' points. Retired collections are intentionally excluded from automatic cleanup and are never automatically physically deleted.

Phase 3's validity contract is strict: a vector may only be returned if its document still exists in SQLite, is not deleted, and the point's `document_version` equals the current SQLite document version. While physical deletion is pending, deleted documents are already absent from authoritative SQLite and must not be surfaced.

## Reconciliation

`POST /api/indexing/reconcile` compares points in every registered collection, including retired collections, with current SQLite documents and versions. `dry_run` defaults to `true` and reports orphaned points (document missing or unavailable), stale-version points, missing current vectors for indexed documents, and registry inconsistencies. Dry-run does not modify SQLite or Qdrant.

Only an explicit `{"dry_run": false}` repairs. Repair deletes orphaned and stale-version point IDs, never a point whose document exists at that current version, and marks documents with missing vectors outdated so a later batch can index them. It does not create, drop, or repair unrelated collections.

## API

| Endpoint | Purpose |
| --- | --- |
| `POST /api/indexing/documents/{document_id}` | Queue one document; returns `run_id` and selected count |
| `POST /api/indexing/batch` | Queue eligible documents up to the configured batch maximum |
| `GET /api/indexing/runs/{run_id}` | Read run status, progress counters, per-document items, and safe errors |
| `GET /api/indexing/status` | Read document state counts, model identity, active collection, cleanup backlog, and Ollama/Qdrant health |
| `POST /api/indexing/retry` | Retry failed/interrupted work; body `{"reset_attempts": false}` by default |
| `POST /api/indexing/reconcile` | Reconcile; body `{"dry_run": true}` by default |

Status includes eligible/indexed/pending/outdated/failed/processing counts; embedding model, digest and dimension; active collection/configuration; whether configuration changed; Ollama and Qdrant availability; pending cleanup and cleanup failures; and the last safe indexing error.

## Stable errors

| Code | Safe meaning / next step |
| --- | --- |
| `embedding_model_missing` | Install the configured model manually with the shown `ollama pull ...` command |
| `embedding_configuration_changed` | The active model identity changed; keep the prior collection active and use an explicit migration workflow |
| `ollama_unavailable` | Check that the local Ollama service is reachable |
| `ollama_timeout` | Check Ollama load and increase the embedding timeout only if appropriate |
| `embedding_request_failed` | Ollama rejected or failed the embedding request; inspect backend logs |
| `embedding_input_too_large` | The persisted chunk exceeds model context; change model context/model rather than silently truncating |
| `invalid_embedding_response` | Ollama returned malformed or non-finite vectors |
| `dimension_mismatch` | The embedding response dimension did not match the active configuration |
| `qdrant_unavailable` | Check local Qdrant health and storage |
| `qdrant_collection_incompatible` | The registered collection does not match the expected vector configuration; do not delete/recreate it automatically |
| `vector_upsert_failed` | Qdrant did not confirm every point in a batch; retry the operation |
| `vector_cleanup_pending` | New points may be persisted while old points await cleanup; the durable outbox retries |
| `interrupted` | A process stopped before finalizing; retry eligible work |
| `max_attempts_exceeded` | The attempt limit was reached; use the explicitly confirmed reset option if desired |

Exception details, service URLs, credentials, and raw infrastructure responses are not returned to the frontend. Diagnostic detail belongs in backend logs.

## Frontend controls

The Documents detail view provides single-document indexing. The Indexing page shows document counts, progress, model/digest/dimension, active collection, service availability, cleanup backlog, and safe last errors. It starts a batch, retries failures, and offers dry-run reconciliation by default. Reset attempts and repair reconciliation require explicit confirmation. No semantic search control is exposed.

## Troubleshooting and resource notes

- **Model missing:** verify `ASTRA_EMBEDDING_MODEL`, then manually run `ollama pull <model>`. Astra does not install it.
- **Model digest changed:** the previous active collection remains selected. Do not point the changed model at the old collection; Phase 2A does not migrate it.
- **Qdrant unavailable:** deletion remains pending in SQLite and retries on a later worker interval/startup. Indexing errors are persisted and safe to retry.
- **Collection incompatible:** preserve the existing collection for investigation. Astra refuses to silently delete or recreate it.
- **Long inference / VRAM pressure:** indexing defaults to one concurrent run and four chunks per Ollama call. Depending on available VRAM and Ollama's configuration, Ollama may unload or swap between `qwen3.5:9b` and the embedding model. This phase does not change `OLLAMA_KEEP_ALIVE`, `OLLAMA_MAX_LOADED_MODELS`, systemd configuration, model storage, host networking, firewall rules, or filesystem permissions.

## Manual collection retirement

Phase 2A provides no automatic retirement or physical deletion endpoint. Before retiring a non-active collection, stop indexing, back up SQLite and Qdrant, verify the `indexing_control.active_configuration_id` does not reference its configuration, confirm there are no active indexing runs and no pending cleanup rows, and reconcile the target collection. Mark the registry row `retired` in a controlled SQLite transaction only after those checks. Retired collections are excluded from deletion-outbox cleanup but remain visible to reconciliation; repair may delete orphaned or stale points, never the collection itself. Physical deletion is a separate, explicit operator action in Qdrant; re-check the exact collection name and configuration ID before deleting it. Never delete an active or unregistered collection as part of routine indexing.
