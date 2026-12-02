import { useCallback, useEffect, useState } from "react";
import {
  getIndexingRun,
  getIndexingStatus,
  indexBatch,
  reconcileIndexing,
  retryIndexing,
} from "../api/indexing";
import type { IndexingRun, IndexingStatus, ReconcileReport } from "../types";

function messageOf(error: unknown) {
  return error instanceof Error
    ? error.message
    : "The request could not be completed.";
}

function availability(value: boolean) {
  return value ? "Available" : "Unavailable";
}

export default function IndexingPage() {
  const [status, setStatus] = useState<IndexingStatus | null>(null);
  const [loading, setLoading] = useState(true);
  const [statusError, setStatusError] = useState("");
  const [actionError, setActionError] = useState("");
  const [actionMessage, setActionMessage] = useState("");
  const [busy, setBusy] = useState(false);
  const [resetAttempts, setResetAttempts] = useState(false);
  const [runId, setRunId] = useState("");
  const [run, setRun] = useState<IndexingRun | null>(null);
  const [runError, setRunError] = useState("");
  const [reconcileReport, setReconcileReport] =
    useState<ReconcileReport | null>(null);

  const refreshStatus = useCallback(async (signal?: AbortSignal) => {
    try {
      const current = await getIndexingStatus(signal);
      if (!signal?.aborted) {
        setStatus(current);
        setStatusError("");
      }
    } catch (error) {
      if (!signal?.aborted) setStatusError(messageOf(error));
    } finally {
      if (!signal?.aborted) setLoading(false);
    }
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    const initialTimer = window.setTimeout(
      () => void refreshStatus(controller.signal),
      0,
    );
    const timer = window.setInterval(
      () => void refreshStatus(controller.signal),
      5000,
    );
    return () => {
      controller.abort();
      window.clearTimeout(initialTimer);
      window.clearInterval(timer);
    };
  }, [refreshStatus]);

  useEffect(() => {
    if (!runId) return;
    const controller = new AbortController();
    let timer: number | undefined;
    async function pollRun() {
      try {
        const current = await getIndexingRun(runId, controller.signal);
        if (controller.signal.aborted) return;
        setRun(current);
        setRunError("");
        if (current.status === "pending" || current.status === "processing") {
          timer = window.setTimeout(() => void pollRun(), 1000);
        } else {
          void refreshStatus(controller.signal);
        }
      } catch (error) {
        if (!controller.signal.aborted) setRunError(messageOf(error));
      }
    }
    void pollRun();
    return () => {
      controller.abort();
      if (timer !== undefined) window.clearTimeout(timer);
    };
  }, [refreshStatus, runId]);

  async function runAction(action: () => Promise<{ run_id: string }>) {
    setBusy(true);
    setActionError("");
    setActionMessage("");
    setReconcileReport(null);
    try {
      const result = await action();
      setRunId(result.run_id);
      setRun(null);
      setActionMessage(`Started indexing run ${result.run_id}.`);
    } catch (error) {
      setActionError(messageOf(error));
    } finally {
      setBusy(false);
    }
  }

  async function handleReconcile(dryRun: boolean) {
    setBusy(true);
    setActionError("");
    setActionMessage("");
    setReconcileReport(null);
    try {
      const report = await reconcileIndexing(dryRun);
      setReconcileReport(report);
      setActionMessage(
        dryRun
          ? "Dry-run reconciliation completed. No repairs were made."
          : "Reconciliation repairs completed.",
      );
      await refreshStatus();
    } catch (error) {
      setActionError(messageOf(error));
    } finally {
      setBusy(false);
    }
  }

  function resetAttemptsAndRetry() {
    if (
      resetAttempts &&
      !window.confirm(
        "Reset indexing attempts for failed documents and retry them?",
      )
    ) {
      return;
    }
    void runAction(() => retryIndexing(resetAttempts));
  }

  function repairReconciliation() {
    if (
      !window.confirm(
        "Delete orphaned and stale-version vectors and requeue documents with missing vectors?",
      )
    ) {
      return;
    }
    void handleReconcile(false);
  }

  const indexedPercent =
    status && status.total_eligible > 0
      ? Math.round((status.indexed / status.total_eligible) * 100)
      : 0;

  return (
    <div className="space-y-6">
      <section className="panel" aria-labelledby="indexing-title">
        <div className="flex flex-wrap items-start justify-between gap-4">
          <div>
            <p className="text-xs font-semibold uppercase tracking-wide text-accent">
              Knowledge indexing
            </p>
            <h2
              className="mt-1 text-xl font-semibold text-ink"
              id="indexing-title"
            >
              Indexing status
            </h2>
            <p className="mt-2 max-w-2xl text-sm text-muted">
              Create and maintain local vector indexes for stored document
              chunks. This does not perform semantic search.
            </p>
          </div>
          <button
            className="rounded-lg border border-slate-300 px-3 py-2 text-sm font-medium disabled:opacity-50"
            disabled={busy}
            onClick={() => void refreshStatus()}
            type="button"
          >
            Refresh status
          </button>
        </div>

        {loading && !status ? (
          <p className="mt-6 text-sm text-muted" role="status">
            Loading indexing status…
          </p>
        ) : statusError && !status ? (
          <div className="mt-6">
            <p className="text-sm text-rose-700" role="alert">
              {statusError}
            </p>
            <button
              className="mt-2 text-sm font-medium text-accent underline"
              onClick={() => void refreshStatus()}
              type="button"
            >
              Try again
            </button>
          </div>
        ) : status ? (
          <>
            <dl className="mt-6 grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
              {[
                ["Eligible", status.total_eligible],
                ["Indexed", status.indexed],
                ["Pending", status.pending],
                ["Outdated", status.outdated],
                ["Failed", status.failed],
                ["Processing", status.processing],
              ].map(([label, count]) => (
                <div className="rounded-xl bg-slate-50 p-4" key={label}>
                  <dt className="text-xs uppercase tracking-wide text-muted">
                    {label}
                  </dt>
                  <dd className="mt-1 text-2xl font-semibold text-ink">
                    {count}
                  </dd>
                </div>
              ))}
            </dl>
            <div className="mt-5">
              <div className="flex justify-between text-sm">
                <span>Indexed documents</span>
                <span>
                  {status.indexed} / {status.total_eligible} ({indexedPercent}%)
                </span>
              </div>
              <progress
                aria-label="Indexing progress"
                className="mt-2 h-3 w-full accent-emerald-700"
                max={Math.max(status.total_eligible, 1)}
                value={status.indexed}
              />
            </div>
            <dl className="mt-5 grid gap-4 border-t border-slate-100 pt-5 text-sm sm:grid-cols-2">
              <div>
                <dt className="text-xs uppercase tracking-wide text-muted">
                  Embedding model
                </dt>
                <dd className="mt-1 break-all">
                  {status.embedding_model ?? "Not configured"}
                </dd>
              </div>
              <div>
                <dt className="text-xs uppercase tracking-wide text-muted">
                  Model digest
                </dt>
                <dd className="mt-1 break-all">
                  {status.embedding_digest ?? "Not available"}
                </dd>
              </div>
              <div>
                <dt className="text-xs uppercase tracking-wide text-muted">
                  Vector dimension
                </dt>
                <dd className="mt-1">
                  {status.embedding_dimension ?? "Not discovered"}
                </dd>
              </div>
              <div>
                <dt className="text-xs uppercase tracking-wide text-muted">
                  Active collection
                </dt>
                <dd className="mt-1 break-all">
                  {status.active_collection ?? "Not created"}
                </dd>
              </div>
              <div>
                <dt className="text-xs uppercase tracking-wide text-muted">
                  Ollama
                </dt>
                <dd className="mt-1">
                  {availability(status.ollama_available)}
                </dd>
              </div>
              <div>
                <dt className="text-xs uppercase tracking-wide text-muted">
                  Qdrant
                </dt>
                <dd className="mt-1">
                  {availability(status.qdrant_available)}
                </dd>
              </div>
              <div>
                <dt className="text-xs uppercase tracking-wide text-muted">
                  Pending vector cleanup
                </dt>
                <dd className="mt-1">
                  {status.pending_cleanup} ({status.cleanup_failures} with
                  failures)
                </dd>
              </div>
            </dl>
            {status.embedding_configuration_changed && (
              <p
                className="mt-4 rounded-lg bg-amber-50 p-3 text-sm text-amber-900"
                role="status"
              >
                The installed embedding configuration differs from the active
                index. The active collection remains unchanged; explicit
                migration is required.
              </p>
            )}
            {status.last_error && (
              <p className="mt-4 rounded-lg bg-rose-50 p-3 text-sm text-rose-800">
                Last indexing error: {status.last_error.message}
              </p>
            )}
            {status.service_error && (
              <p className="mt-4 rounded-lg bg-amber-50 p-3 text-sm text-amber-900">
                {status.service_error.message}
              </p>
            )}
            {statusError && (
              <p className="mt-4 text-sm text-rose-700" role="alert">
                Could not refresh status: {statusError}
              </p>
            )}
          </>
        ) : (
          <p className="mt-6 text-sm text-muted">
            Indexing status is not available.
          </p>
        )}
      </section>

      <section className="panel" aria-labelledby="indexing-actions-title">
        <p className="text-xs font-semibold uppercase tracking-wide text-accent">
          Operations
        </p>
        <h2
          className="mt-1 text-xl font-semibold text-ink"
          id="indexing-actions-title"
        >
          Index and repair
        </h2>
        <div className="mt-5 flex flex-wrap gap-3">
          <button
            className="rounded-lg bg-accent px-4 py-2 text-sm font-semibold text-white disabled:opacity-50"
            disabled={busy}
            onClick={() => void runAction(indexBatch)}
            type="button"
          >
            Start batch indexing
          </button>
          <button
            className="rounded-lg border border-slate-300 px-4 py-2 text-sm font-medium disabled:opacity-50"
            disabled={busy}
            onClick={resetAttemptsAndRetry}
            type="button"
          >
            Retry failed operations
          </button>
          <button
            className="rounded-lg border border-slate-300 px-4 py-2 text-sm font-medium disabled:opacity-50"
            disabled={busy}
            onClick={() => void handleReconcile(true)}
            type="button"
          >
            Run dry-run reconciliation
          </button>
          <button
            className="rounded-lg border border-rose-300 px-4 py-2 text-sm font-medium text-rose-800 disabled:opacity-50"
            disabled={busy}
            onClick={repairReconciliation}
            type="button"
          >
            Repair reconciliation…
          </button>
        </div>
        <label className="mt-4 flex items-start gap-2 text-sm text-muted">
          <input
            aria-label="Reset attempts before retry"
            checked={resetAttempts}
            className="mt-1"
            onChange={(event) => setResetAttempts(event.target.checked)}
            type="checkbox"
          />
          <span>
            Reset attempts before retry
            <span className="block text-xs">
              This resets the current retry limit. Previous run history is
              retained.
            </span>
          </span>
        </label>
        {busy && (
          <p className="mt-4 text-sm text-muted" role="status">
            Working…
          </p>
        )}
        {actionMessage && (
          <p className="mt-4 text-sm text-emerald-800" role="status">
            {actionMessage}
          </p>
        )}
        {actionError && (
          <p className="mt-4 text-sm text-rose-700" role="alert">
            {actionError}
          </p>
        )}
        {runError && (
          <p className="mt-4 text-sm text-rose-700" role="alert">
            Could not load run progress: {runError}
          </p>
        )}
        {run && (
          <div className="mt-5 rounded-xl bg-slate-50 p-4" aria-live="polite">
            <p className="text-sm font-semibold text-ink">
              Run {run.id}: {run.status}
            </p>
            <p className="mt-1 text-sm text-muted">
              {run.selected_documents} documents · {run.indexed_chunks} indexed
              chunks · {run.generated_chunks} generated · {run.reused_chunks}{" "}
              reused · {run.failed_chunks} failed
            </p>
            {run.error_message && (
              <p className="mt-2 text-sm text-rose-700">{run.error_message}</p>
            )}
          </div>
        )}
        {reconcileReport && (
          <div className="mt-5 rounded-xl bg-slate-50 p-4" aria-live="polite">
            <p className="text-sm font-semibold text-ink">
              {reconcileReport.dry_run ? "Dry-run report" : "Repair report"}
            </p>
            <p className="mt-1 text-sm text-muted">
              {reconcileReport.collections_checked} collections and{" "}
              {reconcileReport.points_checked} points checked ·{" "}
              {reconcileReport.orphaned_points} orphaned ·{" "}
              {reconcileReport.stale_version_points} stale-version ·{" "}
              {reconcileReport.missing_vectors} missing vectors
            </p>
            {reconcileReport.registry_inconsistencies.length > 0 && (
              <ul className="mt-2 list-disc pl-5 text-sm text-amber-900">
                {reconcileReport.registry_inconsistencies.map((item) => (
                  <li key={item}>{item}</li>
                ))}
              </ul>
            )}
          </div>
        )}
      </section>
    </div>
  );
}
