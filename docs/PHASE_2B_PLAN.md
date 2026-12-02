# Phase 2B: Safe embedding migration plan

## Status and scope

Milestone 1 (invariants and interfaces) is finalized. Milestone 2 (durable migration persistence) is implemented additively in the backend schema, models, and persistence repository. Mutation-event producers, migration workers, APIs, and frontend changes remain out of scope until their respective milestones.

Phase 2A already indexes persisted SQLite chunks into Qdrant, records state and run history in SQLite, and keeps the selected embedding configuration behind an SQLite pointer. Phase 2B will build a second collection for a target configuration while the current collection remains active, synchronize concurrent document changes, verify the target, and switch the pointer in one SQLite transaction. It does not include retrieval, semantic search, or RAG.

## Finalized migration invariants

1. `IndexingControl.active_configuration_id` is the sole authoritative selector. The source configuration and collection remain active and untouched until a verified target is activated in one SQLite transaction. No Qdrant alias participates in cutover.
2. One migration may be active at a time. A migration always has one recorded source configuration; its target has a different full configuration ID and a distinct, validated collection.
3. The target identity is immutable once resolved: normalized model name, installed-model digest, measured dimension, prefix strategy and exact prefixes, distance, truncation/normalization parameters, canonical configuration JSON, full SHA-256 configuration ID, and deterministic collection name. Persist and verify the same values for every target write.
4. If the installed target model digest changes, or the embed response no longer matches the frozen target configuration, stop the migration, leave the target unactivated, persist `migration_target_changed` or the specific validation error, and preserve the source pointer. Never mutate the target identity or mix vectors from different configurations.
5. Only `ready`, non-deleted documents and their current persisted chunks are eligible. The target must contain every current eligible chunk and no points for deleted/missing documents before cutover.
6. Every document create, content/version update, delete, and Qdrant-payload-relevant metadata change is recorded in the same SQLite transaction as that change. The change journal is the durable catch-up source; the deletion outbox remains the durable physical-cleanup source.
7. Qdrant writes/deletes are idempotent and occur outside SQLite write transactions. A migration item/event is not acknowledged until the corresponding Qdrant operation has been verified.
8. A failed, cancelled, interrupted, or unverifiable migration never changes the active pointer and never deletes the source or target collection. Successful activation retains the previous collection; physical retirement/deletion is explicit and is not automatic.
9. Migration shares the existing inference semaphore, with concurrency fixed at **1**, and uses at most **4 chunks per embedding request**. Document and event processing is paged/keyset-bounded; corpus chunks and vectors are never loaded wholesale into memory.
10. Ordinary Phase 2A API semantics remain active-pointer based. Only the migration worker may write to a `building` target; no change to the normal active configuration is implied by a changed runtime model setting.

## Current architecture

### Embedding identity

[`embedding.py`](../backend/app/services/embedding.py) owns Ollama `/api/tags` and `/api/embed` calls, model digest validation, real-response dimension discovery, the Nomic document/query prefixes, vector validation, deterministic canonical configuration IDs, and collection naming. The configured embedding model is read from `ASTRA_EMBEDDING_MODEL`; no model is downloaded automatically. The configuration ID includes the digest, dimension, prefix strategy and prefixes, distance, truncation policy, and normalization setting.

The client currently embeds with the configured model. Phase 2A checks the active configuration at run start and refuses to write with a different digest. Its document-indexing path also checks the digest after generating a batch and before upserting it. Migration must use the same validation discipline, but direct writes to a non-active target collection must be isolated from the ordinary Phase 2A path.

### SQLite state and lifecycle

[`models.py`](../backend/app/db/models.py) and [`0002_phase2_knowledge_indexing.py`](../backend/migrations/versions/0002_phase2_knowledge_indexing.py) add:

- `embedding_configurations`, uniquely keyed by full configuration ID and collection name, with lifecycle values `active`, `retained`, `building`, `failed`, and `retired`.
- `indexing_control.active_configuration_id`, the SQLite active pointer.
- `document_index_states`, keyed by document and configuration, with version/hash, state, attempts, last run, last successful indexing timestamp, and safe error fields.
- `indexing_runs` and `indexing_run_items`, with status, per-document attempts, progress counters, and error history.
- `vector_cleanup_outbox`, written transactionally with document deletion.

The initial configuration activation is implemented; there is no migration-specific job, snapshot, checkpoint, lease, or catch-up sequence. Database constraints ensure a configuration ID and collection name are unique and the pointer references a registered configuration, but do not enforce exactly one registry row in lifecycle `active`.

### Indexing and Qdrant

[`indexing.py`](../backend/app/services/indexing.py) runs background tasks behind an in-process semaphore, bootstraps the initial configuration, indexes active-configuration documents, processes deletion cleanup, exposes status, and reconciles registered collections. SQLite and the synchronous Qdrant SDK are dispatched to worker threads. Startup currently marks unfinished indexing runs interrupted; it does not resume a durable background queue.

[`qdrant_index.py`](../backend/app/services/qdrant_index.py) uses the pinned official SDK. It validates/creates collections, creates payload indexes, reuses vectors only from the same configuration-filtered collection, batch-upserts deterministic point IDs, verifies persisted points, deletes stale versions, and scans/retrieves/deletes points. It has no collection-delete operation. The deletion worker visits every registered non-retired collection, including `building`, and retries pending outbox work.

Phase 2A reconciliation compares registered collections with authoritative SQLite state, detects orphaned/stale points and missing vectors for indexed documents, and defaults to dry-run. It is not a migration completeness verifier and does not maintain a migration cursor.

### Documents, updates, and deletion

Phase 1 persists documents and chunks in SQLite. Content changes increment `Document.version`, replace chunks, and update each existing per-configuration state to `outdated`. New documents receive active-configuration state when an active configuration exists. Before the initial active configuration exists, new documents have no per-configuration state.

Document deletion and cascading source deletion schedule vector cleanup in the same SQLite transaction as the deletion. Source deletion that preserves documents detaches them from the source without deleting their vectors. The cleanup outbox preserves deleted document IDs independently of the document row. There is no durable general-purpose record of document creation, content updates, metadata updates, or source detachment for a future migration worker.

### API and frontend

[`api/indexing.py`](../backend/app/api/indexing.py) exposes single-document indexing, batch, run details, status, retry, and reconciliation. The manager selects the current active configuration for ordinary runs and intentionally rejects a configuration mismatch. No migration routes or migration status model exist.

[`IndexingPage.tsx`](../frontend/src/components/IndexingPage.tsx) displays Phase 2A state, model/configuration status, service health, cleanup backlog, and actions for batch, retry, and reconciliation. A single-document action is available from the document detail page. There is no migration progress, target-configuration view, start/retry/cancel action, or retention control.

Operational contracts and the current Phase 2B deferral are documented in [`INDEXING.md`](INDEXING.md) and [`ARCHITECTURE.md`](ARCHITECTURE.md).

## Reusable components

1. **Configuration identity and dimension discovery:** reuse `create_embedding_configuration`, `configuration_for_digest`, `OllamaEmbeddingClient`, and the existing model digest/probe behavior. A target configuration must be resolved from its real installed-model digest and real embedding dimension before registering or creating its collection.
2. **Collection registry and pointer:** reuse `embedding_configurations`, `IndexingControl`, and lifecycle states. The target starts `building`; the old configuration remains `active` until cutover.
3. **Per-document state and indexing primitives:** reuse `DocumentIndexState`, chunk paging, chunk fingerprints, deterministic point IDs, same-configuration vector reuse, batch upsert verification, stale-version cleanup, and compare-and-set indexing state updates. Extract or expose the document-to-configuration operation so migration can pass an explicit target configuration without changing which configuration normal Phase 2A requests use.
4. **Runs, retries, and stable errors:** reuse the safe error vocabulary, timestamps, attempt accounting, run/item audit patterns, and API error conventions. Add migration-specific persistence rather than treating a whole-corpus migration as an ordinary batch.
5. **Deletion handling:** reuse the transactional deletion outbox and its collection-scoped cleanup. Migration-specific catch-up still needs to record deletion ordering and must coordinate with active target-collection work.
6. **Reconciliation:** reuse the paged Qdrant scans, authoritative document/version lookup, point-ID calculation, and dry-run/repair conventions. Add target-configuration completeness verification before activation.
7. **Frontend patterns:** reuse the Indexing page's polling, loading/error states, confirmed destructive actions, typed API client, and plain-text rendering.

## Missing architecture

- Durable migration job state, progress checkpoints, ownership/lease, and migration-specific retry/recovery.
- A consistent document snapshot and a transactionally written change journal covering creation, content/version changes, deletion, and vector-payload metadata changes such as source detachment.
- An explicit target-configuration indexing path that does not change `IndexingControl.active_configuration_id`.
- A catch-up worker that replays changes to the target in sequence and only advances its checkpoint after Qdrant writes/deletes are verified.
- A final completeness check against current SQLite documents/chunks and a barrier preventing an unobserved mutation from racing the switch.
- An atomic activation operation that validates expected old/new configuration IDs, migration state, catch-up watermark, and registry lifecycle before changing the pointer.
- Cross-process migration ownership. The existing semaphore and bootstrap lock are process-local and are not a migration lease.
- Migration routes, status/progress types, and UI controls.
- An explicit old-collection retention/retirement protocol. No current SDK service method or API physically deletes collections.

## Proposed architecture

### Persistence additions

Add a new Alembic migration that leaves Phase 2A tables and behavior intact and introduces:

1. **`embedding_migrations`** — one durable coordinator row per migration:
   - ID; source configuration ID; requested target model name; nullable target configuration ID until digest/dimension discovery completes; frozen canonical target JSON once resolved; state; start/end timestamps; snapshot generation/high-water sequence/completion flag; applied sequence; snapshot, catch-up, and verification progress; last heartbeat; lease owner and expiry; attempts/reset audit; safe error code/message; and switched timestamp.
   - A foreign key to the source configuration and, once resolved, a foreign key to the target configuration.
   - A partial unique index allowing at most one active migration across `queued`, `preparing`, `snapshotting`, `snapshot_indexing`, `catching_up`, `verifying`, and `switching`.
2. **`embedding_migration_items`** — bounded, durable work records for snapshot and catch-up documents:
   - Migration ID; document ID snapshot without a cascading document FK; observed version/hash; event sequence or generation; phase; status; attempts; associated indexing run/item; timestamps; and safe error fields.
   - A uniqueness key that permits a later observed version/event for the same document while preventing duplicate active work for the same migration/document/configuration.
3. **`document_change_events`** — an append-only, monotonically sequenced SQLite journal:
   - `sequence INTEGER PRIMARY KEY AUTOINCREMENT`; document ID snapshot; event kind (`upsert`, `delete`, or metadata refresh); observed version/hash when available; and timestamp.
   - No cascading FK to documents, so deletion events survive row deletion.
   - Event kinds and payloads are fixed below under **Event contract**. Add events transactionally at every Phase 1 path, including new-document insertion, changed-content re-ingestion, direct document deletion, cascading source deletion, and source deletion that preserves documents but sets `source_id` to null.
   - Keep events until the active migration acknowledges them. Do not prune an event newer than the oldest active migration cursor. After successful cutover, prune only acknowledged events after the completed checkpoint is durable; a failed migration retains all events it still needs.
4. **`document_vector_work_claims`** — a shared per-document claim for migration writes/catch-up deletes and deletion-outbox work:
   - Document ID snapshot as key; owner kind/ID; monotonically increasing fencing token; claim/lease timestamps; operation kind; and operation state (`idle`, `in_flight`, or `uncertain`).
   - Acquired/renewed/released with short conditional SQLite transactions. Persist `in_flight` before sending a Qdrant mutation and clear it only after confirmed completion. No request is made unless the caller owns the current token. The outbox and migration worker use the same claim so their Qdrant mutations for a document are serialized.

The migration start transaction records the source pointer and configured target model name. Target configuration columns remain null until model digest and dimension discovery finish; after resolution, canonical target fields are write-once. A later model/digest change fails this job and requires a new migration/configuration ID.

Persist migration progress and event checkpoints in SQLite; never use process memory as the source of truth. Existing point IDs and Qdrant writes are deterministic/idempotent, so repeating an item after a crash is safe.

Snapshot progress is derived from persisted items for the migration's current generation: `snapshot_items_total` counts all current-generation snapshot items, and `snapshot_items_done` counts items in `succeeded` or `superseded` status. SQLite triggers keep those counters synchronized in the same transaction as item insertion, status changes, generation changes, or deletion; callers cannot set the counters directly. A new snapshot generation must start incomplete. Failed, interrupted, pending, and processing items are not complete. A migration cannot enter `completed` while any snapshot or catch-up item is nonterminal, and completed items are immutable. Migration items are historical evidence and restrict deletion of their parent migration; document IDs remain snapshots without a document foreign key. Migration and claim rows cannot be deleted or replaced, preserving fencing history and preventing token reset.

All lease-conditioned mutations acquire SQLite's writer lock before sampling UTC time and evaluating expiry. Fencing tokens are strictly monotonic at the database level: releasing a lease or claim does not reset its token, and every new ownership acquisition/reassignment requires a higher token, including when a previous owner ID is reused. Journal readers are bounded by an explicit captured `through_sequence`; every required sequence between the cursor and returned page must be present. A missing sequence raises `migration_event_gap`, and a consumer must not acknowledge past it. Journal pruning remains disabled until migration cursors and retryable migrations have an explicit retention policy.

### Alembic downgrade implications

Downgrading from revision `0004_phase2b_persistence_guards` to `0003_phase2b_persistence` preserves existing rows, but removes protections added by 0004. It drops the SQLite fencing-token monotonicity and acquisition/ABA guards, plus the no-delete/no-replace guards on migration and vector-claim rows. It removes snapshot-counter derivation/consistency, generation-reset, completion, and completed-item immutability triggers, and rebuilds `embedding_migration_items` with `ON DELETE CASCADE` instead of `RESTRICT`. The 0003 state-transition, target-identity immutability, frozen target-registry fields, and document-event update-immutability triggers remain; application-level bounded journal gap checks are not changed by this downgrade.

This downgrade is not a safe operational rollback while a migration or vector-work claim is running: after downgrade, direct database writes no longer receive the 0004 fencing and progress protections, and deleting a migration can cascade-delete its items. Before downgrading, an operator must stop migration-related work, verify migration/claim/item state and required history, and take a database backup.

### Migration state machine

| State               | Allowed transition and guard                                                                                                                                                                                                                                                                                                                                                |
| ------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `queued`            | Created with the current source pointer and configured target model name. Transition to `preparing`; reject a second active migration. No Qdrant writes.                                                                                                                                                                                                                    |
| `preparing`         | Resolve and freeze the target configuration, register it `building`, and create/validate its dedicated collection. Transition to `snapshotting`. Same-identity-as-source fails with `migration_target_same_as_active`.                                                                                                                                                      |
| `snapshotting`      | Capture one coherent SQLite snapshot and persist all snapshot items plus its high-water sequence. Transition to `snapshot_indexing` when the item manifest is complete. An interrupted/incomplete scan is discarded as a generation and recaptured from a new consistent snapshot.                                                                                          |
| `snapshot_indexing` | Index only the frozen manifest's observed version/hash, in bounded pages. A superseded or deleted manifest item is not treated as indexed; its later journal event handles current state. Transition to `catching_up` when all snapshot items are terminal and no target write is in flight.                                                                                |
| `catching_up`       | Replay journal entries strictly after `applied_sequence`. Acknowledge only after target Qdrant work is verified and the cursor is persisted. Transition to `verifying` when caught up.                                                                                                                                                                                      |
| `verifying`         | Compare every current eligible document/chunk and the absence of deleted-document points against the target. New journal entries return the job to `catching_up`; a complete stable check transitions to `switching`.                                                                                                                                                       |
| `switching`         | A short SQLite `BEGIN IMMEDIATE` transaction verifies source pointer, frozen target identity, lease/fencing token, verification watermark, and current journal high-water. On success it atomically updates the pointer, old/new lifecycle, and job status to `completed`. If any guard fails, commit no pointer change and return to catch-up/verification or fail safely. |
| `completed`         | Terminal. The target is active and the source is `retained`; keep old collections indefinitely by default until the explicit retirement checks pass.                                                                                                                                                                                                                        |
| `failed`            | Terminal for the current attempt, but explicitly retryable. Preserve the source pointer and both collections. `POST .../retry` validates the installed target digest, then starts a new audited attempt and resumes from the durable checkpoint; `reset_attempts` is explicit and audited.                                                                                  |
| `cancelled`         | Terminal, permitted only before `switching`. Preserve the source pointer and all collections. A new request is required to start again.                                                                                                                                                                                                                                     |

Use these exact persisted status strings. Use explicit migration status rather than overloading `IndexingRun` status alone. Existing indexing runs/items remain per-attempt audit records and are associated with the migration. A dedicated migration may add the `migration` run kind only if required by the implementation; it must not change existing run transitions or Phase 2A API semantics.

Any nonterminal state may transition to `failed` on an unrecoverable/surfaced error; no failure edge changes the active pointer. `cancelled` is allowed only before `switching`. On failure/cancellation, mark an unactivated target registry row `failed` while preserving its collection; retry returns it to `building` only after frozen-identity validation. `POST .../retry` is the only `failed` exit and resumes from the last durable checkpoint (or restarts target preparation if resolution never completed). `completed` and `cancelled` have no outgoing transitions.

On restart, an unexpired lease remains owned; an expired `idle` claim can be taken with a conditional SQLite update and a higher fencing token. A claim found `in_flight` after owner loss becomes `uncertain`, is not automatically stolen, and blocks outbox completion and migration activation for that document until recovery confirms/reconciles the desired Qdrant state and explicitly resolves the claim. In-flight migration items are never silently successful. Startup resumes eligible jobs only after safely acquiring the migration lease; it never starts a second owner. Confirmed operations whose checkpoint was lost are repeated idempotently; ambiguous operations fail closed rather than allowing a stale Qdrant request to race cleanup.

### Snapshot indexing and catch-up

1. **Resolve target:** create the durable job using the configured target model name and current active source ID, then resolve the target asynchronously (no automatic pull), force-refresh `/api/tags`, discover dimension with a real probe if that exact model/digest is not registered, and compute the full configuration ID. Persist the target configuration ID before collection creation. Reject a target identical to the active configuration.
2. **Prepare target:** register it as `building`, create or validate its distinct collection, and create payload indexes. Never write target vectors to the active collection and never reuse vectors across configuration IDs.
3. **Capture a consistent snapshot:** open one SQLite read transaction and make its first read the journal high-water sequence (`COALESCE(MAX(sequence), 0)`). In that same connection/transaction, page through ready documents in stable key order, capturing each ID, version, and content hash. These reads share one SQLite WAL snapshot, so rows and high-water describe the same committed database state. Keep the read connection open until the scan completes; persist each bounded item page through separate short SQLite write transactions, not through the reader connection. The snapshot is complete only after every page is durable. Events committed after the captured high-water are catch-up work. Do not start snapshot indexing until the full manifest is marked complete.
4. **Recover incomplete snapshot capture:** persist a snapshot generation and `snapshot_complete=false` until every page is stored. After a restart, the old SQLite read snapshot cannot be resumed; discard that incomplete generation's items and recapture from a fresh read transaction with a new generation/high-water. Keep the target collection, but only the current generation may write. Because no indexing begins before manifest completion, an incomplete generation has no migration-written points to reconcile. Never activate an incomplete snapshot.
5. **Index snapshot:** use existing chunk paging and indexing primitives with the explicit frozen target configuration. Before any target Qdrant operation, claim the document and re-read its authoritative current row in SQLite. Process only the manifest's observed version/hash; if it no longer matches or the row was deleted, mark that item superseded and rely on its journal event. Upsert and verify snapshot points before removing older target versions. Compare-and-set target `DocumentIndexState` against the observed version/hash. The old active collection is read-only to migration.
6. **Replay changes:** process journal entries strictly in increasing sequence order. For `upsert` or `metadata_refresh`, reload the latest document and chunks from SQLite and index/refresh that current representation into the target; for `delete`, remove target points filtered by exact document ID. Coalesce only contiguous event ranges after applying the latest authoritative state, and acknowledge every sequence in the range. Never skip an event because its document is now missing.
7. **Checkpoint:** after required Qdrant writes/deletes return with `wait=True` and are verified, persist the item's terminal state and advance `applied_sequence` in one SQLite transaction. A crash after Qdrant succeeds but before this commit leaves the event unacknowledged, causing safe idempotent replay.
8. **Repeat catch-up:** continue until the event cursor equals the current journal high-water. Changes arriving during verification invalidate its watermark and return the worker to catch-up.

### Event contract

`document_change_events` uses this immutable record:

| Field                  | Contract                                                                                                              |
| ---------------------- | --------------------------------------------------------------------------------------------------------------------- |
| `sequence`             | SQLite-assigned monotonically increasing integer primary key; committed insertion order is authoritative.             |
| `document_id_snapshot` | Stable ID with no cascading FK, retained after document deletion.                                                     |
| `event_kind`           | Exactly `upsert`, `delete`, or `metadata_refresh`.                                                                    |
| `document_version`     | Version observed in the mutation transaction for `upsert`/`metadata_refresh`; null for hard delete if no row remains. |
| `content_hash`         | Hash observed in the mutation transaction when a document row exists; null for hard delete.                           |
| `created_at`           | UTC commit-intent timestamp; sequence, not timestamp, determines order.                                               |

`upsert` means reload/index current SQLite document and chunks; event fields are not a stale-content source. `delete` means the target must have no points with that `document_id`. `metadata_refresh` means reload current payload fields and update/re-upsert points using same-configuration vectors; source detachment is a required producer. Event, document mutation and deletion outbox rows commit or roll back together. A failed transaction publishes no event.

Catch-up reads `sequence > applied_sequence ORDER BY sequence`. It may advance the cursor only through events whose effects are durable. Store the earliest retained sequence and detect a gap before replay; if the next required event is missing, fail with `migration_event_gap` and require a fresh snapshot. Retain events needed by failed migrations. The final activation barrier compares the persisted cursor with `MAX(sequence)` while holding the SQLite writer lock.

### Deletion/outbox coordination

The deletion transaction inserts the journal tombstone and durable outbox row before deleting the document; all effects commit together. No Qdrant request runs inside this transaction.

Migration target writes/catch-up deletes and outbox cleanup acquire the same `document_vector_work_claims` key for a document before any Qdrant operation. Claim acquisition serializes through SQLite and returns a fencing token. A migration claim also reads the current document/version/hash: if the row is absent or does not match the manifest, it marks the item superseded and issues no upsert.

Ordering and idempotency guarantees:

1. If migration claims first, it completes or abandons its Qdrant operation and releases the claim; a committed deletion's outbox worker waits, then deletes the document from every registered non-retired collection. Cleanup therefore follows any possible stale upsert.
2. If deletion commits first, a later migration claim sees the missing authoritative row and cannot upsert it. Outbox and journal catch-up may both delete; Qdrant delete is idempotent.
3. If both are queued, only one claim succeeds. The loser retries after release/lease expiry. `applied_sequence` advances only after the migration target operation is verified; `processed_at` is set only after outbox deletion completes across all eligible collections.
4. An expired idle claim is fenced from committing migration progress. If a process dies after persisting `in_flight`, neither migration nor outbox can steal it automatically: mark it `uncertain`, block conflicting vector work and activation for that document, then reconcile against current SQLite state and resolve only after the required final upsert/delete is confirmed.

Outbox selection must account for active migration operations as well as existing indexing work. Pending, unclaimed snapshot items need not block cleanup: a later migration claim re-reads SQLite and skips a deleted row. Hold claims only for a bounded per-document Qdrant operation, never for model inference across the corpus. This serializes conflicting vector mutations without blocking ingestion/deletion transactions.

### Locking and concurrency

- Permit one active migration globally. Enforce this with a partial unique index and acquire/renew a database lease using a conditional update in a short SQLite transaction. An in-process `asyncio.Lock` may reduce contention but is not the correctness boundary.
- Use SQLite's write lock (`BEGIN IMMEDIATE` or equivalent transaction semantics) only for claims, event/cursor updates, and final activation. Do not hold a writer lock across embedding, Qdrant requests, a full-corpus scan, or a long verification pass.
- Reuse the existing inference semaphore; migration inference concurrency is fixed at **1**, with at most **4 chunks per embedding request**. Keep bounded keyset pages for snapshot documents, journal events, chunks and verification. Never load the corpus or all vectors into memory.
- Keep target-configuration document claims unique and use the shared per-document vector-work claim for migration and outbox mutations. Store a fencing token and condition every checkpoint/release on the current owner and token. Persist operation intent before each Qdrant mutation; Qdrant calls have finite explicit timeouts and the claim lease exceeds the maximum operation timeout plus a safety margin. A lost owner with `in_flight` state is quarantined as `uncertain`, not stolen on lease expiry. No event is acknowledged, no outbox item is completed, and no activation proceeds while an uncertain claim can affect the target; resolve it only after reconciliation confirms the final authoritative vector state.
- Normal Phase 2A indexing continues to use the current active pointer. During a migration, ordinary indexing must not infer that the target is active just because the configured model changed; only the migration worker may write to the building collection.
- Document ingestion and deletion remain available. Their SQLite transactions append change events; they do not wait for embeddings/Qdrant. The migration worker catches their effects before cutover.
- The final activation uses `BEGIN IMMEDIATE`: ingestion/deletion writers either commit before the final high-water read and are included in catch-up, or wait until after the pointer switch. No committed document event can fall between the final cursor comparison and pointer update.

### Verification, activation, and failure handling

Before switching, stream through every eligible SQLite document and its chunks and verify the corresponding target points have the expected deterministic point ID, document/chunk IDs, current version, content hash, and full target configuration ID. Verify no target point belongs to a missing/deleted document and that no stale-version points remain. Keep the scan paged; do not load the corpus or vectors into memory.

Perform external Qdrant verification before the final SQLite transaction. Then acquire the short final write barrier and verify:

- The active pointer still equals the migration's recorded source configuration.
- The target is registered, `building`, and still matches its full canonical identity/collection validation.
- The migration owns a valid lease and is in `switching`.
- The snapshot generation is complete and every snapshot item is terminal; no target vector claim is `in_flight` or `uncertain`.
- Its applied journal sequence equals the latest committed change sequence.
- The verification watermark still matches that sequence.

In one SQLite transaction, update the active pointer to the target, set the target lifecycle to `active`, set the previous configuration to `retained`, and mark the migration `completed` with its switch timestamp. If any precondition fails, roll back the transaction and catch up/reverify; never partially update these fields.

Before that commit, every failure leaves the old pointer and old collection untouched and marks the target/migration failed or retryable with a safe error. A crash before commit leaves the old configuration active; a crash after commit observes the complete new state. Do not automatically roll back after a successful switch: the old collection may not include mutations made during migration. Any rollback must first verify or catch up the old collection to current SQLite state, then use a separate guarded pointer transaction.

### Retention and old-collection cleanup

After a successful switch, retain the prior collection and registry row. Do not physically delete it as part of migration or cleanup retries. Provide an explicit retirement operation (or a documented operator-only workflow) that requires:

- A completed migration and proof the candidate collection is not the active pointer.
- No active run/migration/cleanup work referencing it.
- All relevant deletion-outbox work completed.
- A successful authoritative reconciliation and backup.
- A retention period elapsed and no read leases/in-flight retrieval requests using it.

Phase 3 has no search/read-lease implementation yet, so automatic physical deletion must remain disabled until a safe reader-drain contract exists. If an explicit physical-delete API is later added, accept a registered configuration/migration ID rather than an arbitrary collection name, recheck all guards immediately before the Qdrant request, and persist the retirement/deletion audit. Never delete or recreate a collection implicitly after an error.

## API and frontend plan

Extend the existing `/api/indexing` router and typed client:

| Proposed route                                            | Contract                                                                                                                                                                                                                                                                                                                                                                                                        |
| --------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `POST /api/indexing/migrations`                           | Empty request body; target is the currently configured, manually installed embedding model. Return `202` with `{migration_id, state}` after durable job creation. Reject duplicate active migration or a missing active source synchronously (`migration_already_active` / `migration_invalid_state`); dependency/target resolution failures after acceptance become failed job status with stable error codes. |
| `GET /api/indexing/migrations/current`                    | Return the common status object or `null` when no migration is active.                                                                                                                                                                                                                                                                                                                                          |
| `GET /api/indexing/migrations/{migration_id}`             | Return the common migration status object below. Register the literal `/current` route before this parameterized route.                                                                                                                                                                                                                                                                                         |
| `POST /api/indexing/migrations/{migration_id}/retry`      | Empty request body; only a `failed` job may resume. Revalidate frozen target digest, registry and collection, retain attempt history, return `202` with `{migration_id, state}`. A digest/configuration mismatch requires a new migration.                                                                                                                                                                      |
| `POST /api/indexing/migrations/{migration_id}/cancel`     | Empty request body; only pre-`switching` nonterminal work may be cancelled. Return the common status object. Cancellation never changes the active pointer or deletes a collection.                                                                                                                                                                                                                             |
| `POST /api/indexing/migrations/{migration_id}/retire-old` | Validate eligibility and record retirement intent after a successful switch. Return `{source_configuration_id, state: "retained", deletion_performed: false}`. Does not physically delete a collection; physical deletion remains disabled until Phase 3 read leases exist.                                                                                                                                     |

Common status response fields are `migration_id`, `state`, `source_configuration_id`, `target_configuration_id` (nullable only before target resolution), `target_model`, `snapshot_generation`, `snapshot_complete`, `snapshot_items_total`, `snapshot_items_done`, `snapshot_high_water_sequence`, `applied_sequence`, `journal_high_water_sequence`, `event_lag`, `verification_sequence`, `started_at`, `updated_at`, `switched_at`, `error_code`, and `error_message`. Counts are nonnegative integers; nullable values are explicitly `null`; timestamps are UTC ISO-8601. Never return credentials, raw backend exceptions, vectors or document content.

All API errors use the envelope `{ "detail": { "code": "<stable-code>", "message": "<safe-message>" } }`. The `code` is a stable machine contract; client behavior must not branch on `message`. HTTP status mapping: `404` for `migration_not_found`; `409` for duplicate/invalid-state/identity/pointer conflicts; `422` for request validation failures; `503` for synchronously unavailable dependencies; and `500` only for unexpected internal failures with a sanitized message. Once the start endpoint has returned `202`, asynchronous failures are represented in polling data with `state="failed"` and stable `error_code`/safe `error_message`.

Stable migration error codes:

| Code                                   | Meaning / retry policy                                                                                                                               |
| -------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `migration_already_active`             | Another job owns the single active slot; retry after it becomes terminal.                                                                            |
| `migration_not_found`                  | The requested migration ID is not registered.                                                                                                        |
| `migration_invalid_state`              | Operation is not allowed from the current state; no state or pointer change.                                                                         |
| `migration_target_same_as_active`      | Resolved target identity equals the source; create no target writes.                                                                                 |
| `migration_target_unavailable`         | Target model is not installed or Ollama cannot resolve it; retry only after service/model availability.                                              |
| `migration_target_changed`             | Installed model digest or frozen embedding output contract changed; never activate or mutate frozen target; create a new migration after resolution. |
| `migration_target_collection_invalid`  | Deterministic target collection is missing/incompatible with frozen identity; preserve it and require operator investigation.                        |
| `migration_embedding_invalid`          | Embedding response violates frozen dimension/vector contract; do not acknowledge item.                                                               |
| `migration_embedding_unavailable`      | Embedding request failed or timed out; retry with bounded backoff.                                                                                   |
| `migration_qdrant_unavailable`         | Qdrant operation/verification failed or timed out; do not advance item/cursor; retry idempotently.                                                   |
| `migration_vector_operation_uncertain` | Owner was lost with an in-flight Qdrant mutation; quarantine the document claim and block cleanup/activation until reconciliation resolves it.       |
| `migration_event_gap`                  | A required journal sequence is missing; fail safely and create a fresh snapshot/migration.                                                           |
| `migration_lease_lost`                 | Owner/fencing token no longer current; stop work and do not checkpoint.                                                                              |
| `migration_source_changed`             | Active pointer differs from the recorded source at final barrier; do not switch.                                                                     |
| `migration_snapshot_failed`            | Snapshot scan/page persistence failed; incomplete generation is never eligible for activation.                                                       |
| `migration_verification_failed`        | Target completeness check failed; keep source active and catch up/retry or fail.                                                                     |
| `migration_cancelled`                  | Terminal cancellation before switching; source remains active.                                                                                       |
| `migration_internal_error`             | Unexpected sanitized failure; retain both collections and source pointer; operator review before retry.                                              |

Add migration information to `GET /api/indexing/status`: current active configuration, target configuration, migration state, snapshot and catch-up counters/lag, verification result, and safe last error. Keep existing Phase 2A endpoints and their active-pointer semantics unchanged. Use stable error codes and safe messages; never expose raw Ollama/Qdrant exception text.

Update the Indexing page with active-versus-target identities, overall progress, snapshot/catch-up/verification phases, current event lag, and failure/restart state. Add start, retry, and pre-switch cancel actions with clear confirmation and loading/success/error states. Explain that the old collection remains active until cutover and retained after success. Render all server strings as plain text; do not add semantic search.

## Test strategy

All unit/backend tests remain hermetic: mock Ollama only and use real `QdrantClient(":memory:")` for collections, filters, upserts, verification, and deletes. Keep a separate optional Compose-Qdrant/Ollama integration suite behind explicit environment variables.

### Persistence and state-machine tests

- Alembic upgrade from a Phase 1 database preserves documents/chunks and installs migration schema/constraints.
- One active migration constraint; valid/invalid state transitions; target/source FK and lifecycle invariants.
- Lease acquisition, heartbeat, expiry, competing worker claims, and restart takeover.
- Snapshot watermark and event ordering; all create/update/delete/source-detach paths append events in the same transaction as the authoritative mutation.
- Migration item retries, attempt caps/reset audit, interruption recovery, and idempotent checkpoint advancement.
- Atomic switch updates pointer, registry states, and job status together; injected transaction failure leaves all three unchanged.

### Service and Qdrant tests

- Target uses a distinct collection for digest, dimension, or prefix changes; old active collection remains intact and selected while snapshot/catch-up runs.
- Snapshot paging handles empty and large corpora without loading all chunks; same-config target reuse works, cross-config reuse never occurs.
- Update/new-document/delete/source-detach events during snapshot and catch-up are all reflected in target metadata, version, vectors, or deletions.
- Crash after target upsert but before checkpoint, after checkpoint, during catch-up, during verification, and immediately before pointer switch; restart/retry is idempotent.
- Qdrant unavailable, incompatible target collection, Ollama missing/timeout, invalid vectors, and digest change fail safely without switching the pointer.
- Verification catches missing, wrong-config, wrong-version, wrong-hash, duplicate/stale, and deleted-document points; a new event during verification forces another catch-up pass.
- Active collection queries continue to resolve to the old pointer until the atomic switch; after switch, new reads resolve to the target while the old collection remains present.
- Retention guards reject active/current collections, unexpired retention, active leases/work, pending cleanup, and failed reconciliation.

### API, frontend, and end-to-end tests

- API validation, duplicate-start conflicts, status/progress shapes, audited retry behavior, cancellation boundaries, safe error codes, and dry-run/repair behavior.
- Frontend tests for active/target status, progress polling, starting, retry confirmation, cancellation confirmation, errors, and terminal success/failure states.
- Optional end-to-end run against real Ollama and Compose Qdrant: migrate a small corpus while creating, updating, and deleting documents; confirm the old pointer remains active during work, the target is complete before activation, the pointer changes once, and the old collection is retained.
- Run all existing Phase 0/1/2A backend and frontend suites unchanged to protect current behavior.

## Implementation milestones

| Milestone                                              | Work                                                                                                                                                                          | Exit criteria                                                                                                              |
| ------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| 1. Freeze invariants and interfaces — **finalized**    | Freeze source/target and snapshot invariants, state names/transitions, event and deletion contracts, API shapes/error codes, resource bounds, and locking/cutover guarantees. | This document defines the contracts; no Phase 2A behavior changes.                                                         |
| 2. Add durable migration persistence — **implemented** | Add Alembic migration/job/item/event/shared-claim tables, active-job uniqueness, sequence/generation/lease fields, constraints, and fenced persistence operations.            | SQLite upgrade, migration state, event/checkpoint/claim, and Phase 2A preservation tests pass; no producers/workers added. |
| 3. Capture document mutations                          | Add transactional change events for create, content update, delete, cascading source delete, and source-detach metadata changes.                                              | Failure-injection tests prove no committed mutation can be missed by an active migration.                                  |
| 4. Build target snapshot worker                        | Generalize the existing document-to-config indexing primitive to accept an explicit target configuration; add target collection preparation and paged snapshot indexing.      | Real in-memory Qdrant tests prove target writes are isolated, idempotent, and do not change the active pointer.            |
| 5. Add catch-up and restart recovery                   | Replay journal events with durable cursors, handle deletions/metadata refresh, claim leases, and resume expired work after restart.                                           | Concurrent mutation, crash/retry, and duplicate-worker tests pass.                                                         |
| 6. Verify and cut over atomically                      | Add target completeness verification and final watermark barrier; switch pointer and lifecycle/job state in one SQLite transaction.                                           | Old pointer survives every injected pre-switch failure; exactly one atomic successful switch occurs.                       |
| 7. Add migration API and UI                            | Add start/status/retry/cancel/retirement APIs and Indexing-page migration controls/progress.                                                                                  | API/frontend tests cover all states, confirmations, errors, and polling.                                                   |
| 8. Retention, docs, and full validation                | Add explicit safe retirement/physical-delete policy, operational guidance, optional live integration tests, and run all project quality gates.                                | Full Phase 0/1/2A regression suite passes; real migration integration validates cutover and retention.                     |

Milestones 2–6 form the migration core. Do not build the UI or physical collection deletion path before catch-up, verification, and atomic activation are proven.

## Risks and unresolved decisions

1. **Snapshot cost:** the consistent read transaction can hold a long-lived SQLite WAL reader while bounded item pages are written. Measure WAL growth and writer latency at expected corpus size; never hold a write lock during model/Qdrant work.
2. **High update churn:** a continuously changing corpus can keep catch-up behind. Expose lag, prioritize catch-up, and leave the old pointer active if the worker cannot reach a stable barrier.
3. **Ollama availability and VRAM:** the configured target model must already be installed; concurrency and embedding batch size remain fixed at 1 and 4. Validate realistic memory use without altering host Ollama configuration.
4. **Expired vector-operation claims:** SQLite fencing cannot cancel a Qdrant request already in flight. The defined fail-closed `uncertain` claim behavior must be implemented and proven with injected crash/timeout tests before enabling automatic lease takeover or declaring deletion complete.
5. **Reader drain:** Phase 3 search/read leases do not exist. Keep old collections retained and physical deletion disabled until a concrete no-in-flight-read guarantee is available.
6. **Post-switch rollback:** the old collection may not include mutations captured only in the target. Automatic pointer rollback is unsafe; any rollback must first prove or restore old-collection completeness.
7. **Existing target collection:** if a collection with the deterministic target name exists but does not validate against the exact registry/configuration, fail safely. Never delete/recreate it automatically.
8. **Failed-job journal retention:** retryable failed migrations still need their events, which may cause unbounded journal growth if never retried. Define an explicit operator abandonment/retention policy before implementing pruning; never prune events needed by a retry.
9. **Collection retention policy:** define minimum retention duration and operator confirmation requirements before adding physical deletion. Registry tombstones and deletion audit must remain durable.
