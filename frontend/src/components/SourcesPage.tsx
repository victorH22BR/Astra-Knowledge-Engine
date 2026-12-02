import { useCallback, useEffect, useState, type FormEvent } from "react";
import {
  ApiError,
  createSource,
  deleteSource,
  getIngestion,
  ingestSource,
  listSources,
  submitUrl,
  updateSource,
} from "../api/knowledge";
import type { IngestionRun, Source, SourceCategory } from "../types";
import IngestionTracker from "./IngestionTracker";
import {
  categories,
  categoryLabel,
  displayDate,
  errorLabel,
  isActiveRun,
  runStatusLabel,
} from "./knowledgeLabels";

function messageOf(error: unknown) {
  return error instanceof Error
    ? error.message
    : "The request could not be completed.";
}

export default function SourcesPage() {
  const [sources, setSources] = useState<Source[]>([]);
  const [total, setTotal] = useState(0);
  const [categoryFilter, setCategoryFilter] = useState<SourceCategory | "">("");
  const [enabledFilter, setEnabledFilter] = useState<"all" | "true" | "false">(
    "all",
  );
  const [offset, setOffset] = useState(0);
  const [loading, setLoading] = useState(true);
  const [loadError, setLoadError] = useState("");
  const [actionError, setActionError] = useState("");
  const [submittingSource, setSubmittingSource] = useState(false);
  const [submittingUrl, setSubmittingUrl] = useState(false);
  const [sourceError, setSourceError] = useState("");
  const [urlError, setUrlError] = useState("");
  const [trackedRun, setTrackedRun] = useState<IngestionRun | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<Source | null>(null);
  const [editingId, setEditingId] = useState<string | null>(null);

  const loadSources = useCallback(
    async (signal?: AbortSignal) => {
      setLoading(true);
      setLoadError("");
      try {
        const page = await listSources(
          {
            category: categoryFilter || undefined,
            enabled:
              enabledFilter === "all" ? undefined : enabledFilter === "true",
            limit: 20,
            offset,
          },
          signal,
        );
        if (!signal?.aborted) {
          setSources(page.items);
          setTotal(page.total);
        }
      } catch (error) {
        if (!signal?.aborted) setLoadError(messageOf(error));
      } finally {
        if (!signal?.aborted) setLoading(false);
      }
    },
    [categoryFilter, enabledFilter, offset],
  );

  useEffect(() => {
    const controller = new AbortController();
    const timer = window.setTimeout(() => {
      void loadSources(controller.signal);
    }, 0);
    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [loadSources]);

  const refreshAfterRun = useCallback(() => {
    void loadSources();
  }, [loadSources]);

  async function handleAddSource(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setSubmittingSource(true);
    setSourceError("");
    setActionError("");
    const form = event.currentTarget;
    const data = new FormData(form);
    try {
      await createSource({
        name: String(data.get("name") ?? ""),
        url: String(data.get("url") ?? ""),
        description: String(data.get("description") ?? ""),
        category: String(data.get("category") ?? "other") as SourceCategory,
      });
      form.reset();
      setOffset(0);
      await loadSources();
    } catch (error) {
      setSourceError(messageOf(error));
    } finally {
      setSubmittingSource(false);
    }
  }

  async function handleToggle(source: Source) {
    setActionError("");
    try {
      await updateSource(source.id, { enabled: !source.enabled });
      await loadSources();
    } catch (error) {
      setActionError(messageOf(error));
    }
  }

  async function handleSourceIngest(source: Source) {
    setActionError("");
    try {
      const run = await ingestSource(source.id);
      setTrackedRun(run);
      await loadSources();
    } catch (error) {
      if (error instanceof ApiError && error.existingRunId) {
        try {
          setTrackedRun(await getIngestion(error.existingRunId));
        } catch (lookupError) {
          setActionError(messageOf(lookupError));
        }
      } else {
        setActionError(messageOf(error));
      }
    }
  }

  async function handleOneTimeIngest(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setSubmittingUrl(true);
    setUrlError("");
    setActionError("");
    const form = event.currentTarget;
    const data = new FormData(form);
    try {
      const run = await submitUrl(
        String(data.get("url") ?? ""),
        String(data.get("category") ?? "other") as SourceCategory,
      );
      setTrackedRun(run);
      form.reset();
    } catch (error) {
      if (error instanceof ApiError && error.existingRunId) {
        try {
          setTrackedRun(await getIngestion(error.existingRunId));
          setUrlError("This URL already has an active run. Tracking that run.");
        } catch (lookupError) {
          setUrlError(messageOf(lookupError));
        }
      } else {
        setUrlError(messageOf(error));
      }
    } finally {
      setSubmittingUrl(false);
    }
  }

  async function handleEdit(event: FormEvent<HTMLFormElement>, source: Source) {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    setActionError("");
    try {
      await updateSource(source.id, {
        name: String(data.get("name") ?? ""),
        description: String(data.get("description") ?? ""),
        category: String(data.get("category") ?? "other") as SourceCategory,
      });
      setEditingId(null);
      await loadSources();
    } catch (error) {
      setActionError(messageOf(error));
    }
  }

  async function confirmDelete(deleteDocuments: boolean) {
    if (!deleteTarget) return;
    setActionError("");
    try {
      await deleteSource(deleteTarget.id, deleteDocuments);
      setDeleteTarget(null);
      await loadSources();
    } catch (error) {
      setActionError(messageOf(error));
    }
  }

  return (
    <div className="space-y-6">
      <section className="panel">
        <div className="mb-5">
          <p className="text-xs font-semibold uppercase tracking-wide text-accent">
            Knowledge ingestion
          </p>
          <h2 className="mt-1 text-xl font-semibold text-ink">Add a source</h2>
          <p className="mt-1 text-sm text-muted">
            Register one public web page. Astra does not crawl linked pages.
          </p>
        </div>
        <form className="grid gap-4 md:grid-cols-2" onSubmit={handleAddSource}>
          <label className="block text-sm font-medium text-ink">
            Source name
            <input
              autoComplete="off"
              className="mt-1 w-full rounded-lg border border-slate-300 px-3 py-2 font-normal"
              maxLength={160}
              name="name"
              required
            />
          </label>
          <label className="block text-sm font-medium text-ink">
            Public page URL
            <input
              autoComplete="url"
              className="mt-1 w-full rounded-lg border border-slate-300 px-3 py-2 font-normal"
              maxLength={2048}
              name="url"
              placeholder="https://docs.example.com/guide"
              required
              type="url"
            />
          </label>
          <label className="block text-sm font-medium text-ink">
            Category
            <select
              className="mt-1 w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-normal"
              defaultValue="other"
              name="category"
            >
              {categories.map((category) => (
                <option key={category.value} value={category.value}>
                  {category.label}
                </option>
              ))}
            </select>
          </label>
          <label className="block text-sm font-medium text-ink">
            Description (optional)
            <input
              className="mt-1 w-full rounded-lg border border-slate-300 px-3 py-2 font-normal"
              maxLength={2000}
              name="description"
            />
          </label>
          {sourceError && (
            <p className="text-sm text-rose-700 md:col-span-2" role="alert">
              {sourceError}
            </p>
          )}
          <div className="md:col-span-2">
            <button
              className="rounded-lg bg-accent px-4 py-2 text-sm font-semibold text-white disabled:opacity-60"
              disabled={submittingSource}
              type="submit"
            >
              {submittingSource ? "Adding source…" : "Add source"}
            </button>
          </div>
        </form>
      </section>

      <section className="panel">
        <div className="flex flex-wrap items-end justify-between gap-4">
          <div>
            <p className="text-xs font-semibold uppercase tracking-wide text-accent">
              One-time ingestion
            </p>
            <h2 className="mt-1 text-xl font-semibold text-ink">
              Ingest a URL
            </h2>
            <p className="mt-1 text-sm text-muted">
              This creates a document without registering a source.
            </p>
          </div>
        </div>
        <form
          className="mt-5 grid gap-4 md:grid-cols-[1fr_15rem_auto]"
          onSubmit={handleOneTimeIngest}
        >
          <label className="block text-sm font-medium text-ink">
            URL
            <input
              autoComplete="url"
              className="mt-1 w-full rounded-lg border border-slate-300 px-3 py-2 font-normal"
              maxLength={2048}
              name="url"
              placeholder="https://example.com/article"
              required
              type="url"
            />
          </label>
          <label className="block text-sm font-medium text-ink">
            Category
            <select
              className="mt-1 w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-normal"
              defaultValue="other"
              name="category"
            >
              {categories.map((category) => (
                <option key={category.value} value={category.value}>
                  {category.label}
                </option>
              ))}
            </select>
          </label>
          <button
            className="self-end rounded-lg border border-accent px-4 py-2 text-sm font-semibold text-accent disabled:opacity-60"
            disabled={submittingUrl}
            type="submit"
          >
            {submittingUrl ? "Submitting…" : "Ingest URL"}
          </button>
          {urlError && (
            <p className="text-sm text-rose-700 md:col-span-3" role="alert">
              {urlError}
            </p>
          )}
        </form>
      </section>

      {trackedRun && (
        <IngestionTracker
          initialRun={trackedRun}
          key={trackedRun.id}
          onTerminal={refreshAfterRun}
        />
      )}

      <section className="panel">
        <div className="flex flex-wrap items-end justify-between gap-4">
          <div>
            <p className="text-xs font-semibold uppercase tracking-wide text-accent">
              Registered sources
            </p>
            <h2 className="mt-1 text-xl font-semibold text-ink">Sources</h2>
          </div>
          <div className="flex flex-wrap gap-3">
            <label className="text-sm text-muted">
              Category
              <select
                aria-label="Filter sources by category"
                className="ml-2 rounded-lg border border-slate-300 bg-white px-2 py-1.5 text-ink"
                onChange={(event) => {
                  setCategoryFilter(event.target.value as SourceCategory | "");
                  setOffset(0);
                }}
                value={categoryFilter}
              >
                <option value="">All categories</option>
                {categories.map((category) => (
                  <option key={category.value} value={category.value}>
                    {category.label}
                  </option>
                ))}
              </select>
            </label>
            <label className="text-sm text-muted">
              Enabled
              <select
                aria-label="Filter sources by enabled status"
                className="ml-2 rounded-lg border border-slate-300 bg-white px-2 py-1.5 text-ink"
                onChange={(event) => {
                  setEnabledFilter(
                    event.target.value as "all" | "true" | "false",
                  );
                  setOffset(0);
                }}
                value={enabledFilter}
              >
                <option value="all">All</option>
                <option value="true">Enabled</option>
                <option value="false">Disabled</option>
              </select>
            </label>
          </div>
        </div>
        {actionError && (
          <p className="mt-4 text-sm text-rose-700" role="alert">
            {actionError}
          </p>
        )}
        {loading ? (
          <p className="mt-6 text-sm text-muted">Loading sources…</p>
        ) : loadError ? (
          <div className="mt-6">
            <p className="text-sm text-rose-700" role="alert">
              {loadError}
            </p>
            <button
              className="mt-2 text-sm font-medium text-accent underline"
              onClick={() => void loadSources()}
              type="button"
            >
              Try again
            </button>
          </div>
        ) : sources.length === 0 ? (
          <p className="mt-6 text-sm text-muted">
            No sources match these filters.
          </p>
        ) : (
          <ul className="mt-5 divide-y divide-slate-100">
            {sources.map((source) => (
              <li className="py-5" key={source.id}>
                <div className="flex flex-wrap items-start justify-between gap-4">
                  <div className="min-w-0">
                    <h3 className="font-semibold text-ink">{source.name}</h3>
                    <p className="mt-1 break-all text-sm text-muted">
                      {source.host}
                    </p>
                    {source.description && (
                      <p className="mt-1 text-sm text-muted">
                        {source.description}
                      </p>
                    )}
                    <div className="mt-3 flex flex-wrap gap-x-5 gap-y-1 text-xs text-muted">
                      <span>{categoryLabel(source.category)}</span>
                      <span>{source.enabled ? "Enabled" : "Disabled"}</span>
                      <span>
                        Last successful ingestion:{" "}
                        {displayDate(source.last_ingested_at)}
                      </span>
                      <span>
                        Last run: {runStatusLabel(source.last_run_status)}
                        {source.last_run_error_code
                          ? ` — ${errorLabel(source.last_run_error_code)}`
                          : ""}
                      </span>
                    </div>
                  </div>
                  <div className="flex flex-wrap gap-2">
                    <button
                      className="rounded-md border border-slate-300 px-3 py-1.5 text-sm disabled:opacity-50"
                      disabled={
                        !source.enabled || isActiveRun(source.last_run_status)
                      }
                      onClick={() => void handleSourceIngest(source)}
                      type="button"
                    >
                      Ingest
                    </button>
                    <button
                      className="rounded-md border border-slate-300 px-3 py-1.5 text-sm"
                      onClick={() => {
                        setEditingId(
                          editingId === source.id ? null : source.id,
                        );
                        setActionError("");
                      }}
                      type="button"
                    >
                      {editingId === source.id ? "Cancel edit" : "Edit"}
                    </button>
                    <button
                      className="rounded-md border border-slate-300 px-3 py-1.5 text-sm"
                      onClick={() => void handleToggle(source)}
                      type="button"
                    >
                      {source.enabled ? "Disable" : "Enable"}
                    </button>
                    <button
                      className="rounded-md border border-rose-300 px-3 py-1.5 text-sm text-rose-700"
                      onClick={() => setDeleteTarget(source)}
                      type="button"
                    >
                      Delete
                    </button>
                  </div>
                </div>
                {editingId === source.id && (
                  <form
                    className="mt-4 grid gap-3 rounded-lg bg-slate-50 p-4 md:grid-cols-3"
                    onSubmit={(event) => void handleEdit(event, source)}
                  >
                    <label className="text-sm font-medium text-ink">
                      Name
                      <input
                        className="mt-1 w-full rounded border border-slate-300 px-2 py-1.5 font-normal"
                        defaultValue={source.name}
                        maxLength={160}
                        name="name"
                        required
                      />
                    </label>
                    <label className="text-sm font-medium text-ink">
                      Description
                      <input
                        className="mt-1 w-full rounded border border-slate-300 px-2 py-1.5 font-normal"
                        defaultValue={source.description ?? ""}
                        maxLength={2000}
                        name="description"
                      />
                    </label>
                    <label className="text-sm font-medium text-ink">
                      Category
                      <select
                        className="mt-1 w-full rounded border border-slate-300 bg-white px-2 py-1.5 font-normal"
                        defaultValue={source.category}
                        name="category"
                      >
                        {categories.map((category) => (
                          <option key={category.value} value={category.value}>
                            {category.label}
                          </option>
                        ))}
                      </select>
                    </label>
                    <button
                      className="rounded-lg bg-accent px-3 py-2 text-sm font-semibold text-white md:col-span-3 md:justify-self-start"
                      type="submit"
                    >
                      Save changes
                    </button>
                  </form>
                )}
              </li>
            ))}
          </ul>
        )}
        {!loading && !loadError && total > 20 && (
          <div className="mt-5 flex items-center justify-between border-t border-slate-100 pt-4">
            <p className="text-sm text-muted">
              Showing {offset + 1}–{Math.min(offset + sources.length, total)} of{" "}
              {total}
            </p>
            <div className="flex gap-2">
              <button
                className="rounded-md border border-slate-300 px-3 py-1.5 text-sm disabled:opacity-50"
                disabled={offset === 0}
                onClick={() => setOffset(Math.max(0, offset - 20))}
                type="button"
              >
                Previous
              </button>
              <button
                className="rounded-md border border-slate-300 px-3 py-1.5 text-sm disabled:opacity-50"
                disabled={offset + 20 >= total}
                onClick={() => setOffset(offset + 20)}
                type="button"
              >
                Next
              </button>
            </div>
          </div>
        )}
      </section>

      {deleteTarget && (
        <div
          aria-labelledby="delete-source-title"
          aria-modal="true"
          className="fixed inset-0 z-30 grid place-items-center bg-slate-950/40 p-4"
          role="dialog"
        >
          <div className="w-full max-w-lg rounded-2xl bg-white p-6 shadow-xl">
            <h2
              className="text-lg font-semibold text-ink"
              id="delete-source-title"
            >
              Delete {deleteTarget.name}?
            </h2>
            <p className="mt-2 text-sm text-muted">
              Choose whether to keep the documents currently associated with
              this source.
            </p>
            <div className="mt-5 flex flex-wrap justify-end gap-2">
              <button
                className="rounded-lg border border-slate-300 px-3 py-2 text-sm"
                onClick={() => setDeleteTarget(null)}
                type="button"
              >
                Cancel
              </button>
              <button
                className="rounded-lg border border-accent px-3 py-2 text-sm font-medium text-accent"
                onClick={() => void confirmDelete(false)}
                type="button"
              >
                Delete source, keep documents
              </button>
              <button
                className="rounded-lg bg-rose-700 px-3 py-2 text-sm font-semibold text-white"
                onClick={() => void confirmDelete(true)}
                type="button"
              >
                Delete source and documents
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
