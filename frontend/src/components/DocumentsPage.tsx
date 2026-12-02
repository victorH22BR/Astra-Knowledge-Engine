import {
  useCallback,
  useEffect,
  useRef,
  useState,
  type FormEvent,
} from "react";
import {
  deleteDocument,
  getDocument,
  listChunks,
  listDocuments,
  listSources,
} from "../api/knowledge";
import { indexDocument } from "../api/indexing";
import type {
  Chunk,
  DocumentDetail,
  DocumentSummary,
  Page,
  Source,
  SourceCategory,
} from "../types";
import { categories, categoryLabel, displayDate } from "./knowledgeLabels";

function messageOf(error: unknown) {
  return error instanceof Error
    ? error.message
    : "The request could not be completed.";
}

function safeExternalUrl(value: string | null) {
  if (!value) return null;
  try {
    const url = new URL(value);
    return url.protocol === "http:" || url.protocol === "https:"
      ? url.href
      : null;
  } catch {
    return null;
  }
}

export default function DocumentsPage() {
  const [documents, setDocuments] = useState<DocumentSummary[]>([]);
  const [sources, setSources] = useState<Source[]>([]);
  const [sourceOptionsError, setSourceOptionsError] = useState("");
  const [total, setTotal] = useState(0);
  const [category, setCategory] = useState<SourceCategory | "">("");
  const [sourceId, setSourceId] = useState("");
  const [search, setSearch] = useState("");
  const [appliedSearch, setAppliedSearch] = useState("");
  const [offset, setOffset] = useState(0);
  const [loading, setLoading] = useState(true);
  const [loadError, setLoadError] = useState("");
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [detail, setDetail] = useState<DocumentDetail | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState("");
  const [chunks, setChunks] = useState<Chunk[]>([]);
  const [chunkTotal, setChunkTotal] = useState(0);
  const [chunkOffset, setChunkOffset] = useState(0);
  const [chunksRequested, setChunksRequested] = useState(false);
  const [chunksLoading, setChunksLoading] = useState(false);
  const [chunksError, setChunksError] = useState("");
  const [deleteTarget, setDeleteTarget] = useState<DocumentDetail | null>(null);
  const [actionError, setActionError] = useState("");
  const [indexingBusy, setIndexingBusy] = useState(false);
  const [indexingMessage, setIndexingMessage] = useState("");
  const [indexingError, setIndexingError] = useState("");
  const chunksAbort = useRef<AbortController | null>(null);

  const loadDocuments = useCallback(
    async (signal?: AbortSignal) => {
      setLoading(true);
      setLoadError("");
      try {
        const page = await listDocuments(
          {
            category: category || undefined,
            source_id: sourceId || undefined,
            q: appliedSearch || undefined,
            limit: 20,
            offset,
          },
          signal,
        );
        if (!signal?.aborted) {
          setDocuments(page.items);
          setTotal(page.total);
        }
      } catch (error) {
        if (!signal?.aborted) setLoadError(messageOf(error));
      } finally {
        if (!signal?.aborted) setLoading(false);
      }
    },
    [appliedSearch, category, offset, sourceId],
  );

  useEffect(() => {
    const controller = new AbortController();
    const timer = window.setTimeout(() => {
      void loadDocuments(controller.signal);
    }, 0);
    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [loadDocuments]);

  useEffect(() => {
    const controller = new AbortController();
    void listSources({ limit: 100 }, controller.signal)
      .then((page: Page<Source>) => setSources(page.items))
      .catch((error: unknown) => {
        if (!controller.signal.aborted) setSourceOptionsError(messageOf(error));
      });
    return () => controller.abort();
  }, []);

  useEffect(
    () => () => {
      chunksAbort.current?.abort();
    },
    [selectedId],
  );

  useEffect(() => {
    if (!selectedId) {
      return;
    }
    const controller = new AbortController();
    const timer = window.setTimeout(() => {
      setDetailLoading(true);
      setDetailError("");
      setDetail(null);
      setChunks([]);
      setChunksRequested(false);
      setChunksLoading(false);
      setChunksError("");
      void getDocument(selectedId, controller.signal)
        .then((value) => {
          if (!controller.signal.aborted) setDetail(value);
        })
        .catch((error: unknown) => {
          if (!controller.signal.aborted) setDetailError(messageOf(error));
        })
        .finally(() => {
          if (!controller.signal.aborted) setDetailLoading(false);
        });
    }, 0);
    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [selectedId]);

  const loadChunks = useCallback(
    async (nextOffset: number) => {
      if (!selectedId) return;
      setChunksRequested(true);
      setChunksLoading(true);
      setChunksError("");
      chunksAbort.current?.abort();
      const controller = new AbortController();
      chunksAbort.current = controller;
      try {
        const page = await listChunks(
          selectedId,
          20,
          nextOffset,
          controller.signal,
        );
        if (controller.signal.aborted) return;
        setChunks(page.items);
        setChunkTotal(page.total);
        setChunkOffset(nextOffset);
      } catch (error) {
        if (!controller.signal.aborted) setChunksError(messageOf(error));
      } finally {
        if (!controller.signal.aborted) setChunksLoading(false);
      }
    },
    [selectedId],
  );

  async function handleDelete() {
    if (!deleteTarget) return;
    setActionError("");
    try {
      await deleteDocument(deleteTarget.id);
      setDeleteTarget(null);
      setSelectedId(null);
      await loadDocuments();
    } catch (error) {
      setActionError(messageOf(error));
    }
  }

  async function handleIndexDocument() {
    if (!detail) return;
    setIndexingBusy(true);
    setIndexingError("");
    setIndexingMessage("");
    try {
      const run = await indexDocument(detail.id);
      setIndexingMessage(`Indexing run started: ${run.run_id}`);
    } catch (error) {
      setIndexingError(messageOf(error));
    } finally {
      setIndexingBusy(false);
    }
  }

  function applySearch(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setOffset(0);
    setAppliedSearch(search.trim());
  }

  return (
    <div className="space-y-6">
      <section className="panel">
        <div className="flex flex-wrap items-end justify-between gap-4">
          <div>
            <p className="text-xs font-semibold uppercase tracking-wide text-accent">
              Stored knowledge
            </p>
            <h2 className="mt-1 text-xl font-semibold text-ink">Documents</h2>
          </div>
          <form className="flex flex-wrap gap-2" onSubmit={applySearch}>
            <label className="sr-only" htmlFor="document-search">
              Search document titles
            </label>
            <input
              className="rounded-lg border border-slate-300 px-3 py-2 text-sm"
              id="document-search"
              maxLength={500}
              onChange={(event) => setSearch(event.target.value)}
              placeholder="Search titles"
              value={search}
            />
            <button
              className="rounded-lg border border-slate-300 px-3 py-2 text-sm font-medium"
              type="submit"
            >
              Search
            </button>
          </form>
        </div>
        <div className="mt-4 flex flex-wrap gap-4">
          <label className="text-sm text-muted">
            Category
            <select
              aria-label="Filter documents by category"
              className="ml-2 rounded-lg border border-slate-300 bg-white px-2 py-1.5 text-ink"
              onChange={(event) => {
                setCategory(event.target.value as SourceCategory | "");
                setOffset(0);
              }}
              value={category}
            >
              <option value="">All categories</option>
              {categories.map((item) => (
                <option key={item.value} value={item.value}>
                  {item.label}
                </option>
              ))}
            </select>
          </label>
          {sourceOptionsError && (
            <p className="self-center text-sm text-rose-700" role="alert">
              Could not load source filters: {sourceOptionsError}
            </p>
          )}
          <label className="text-sm text-muted">
            Source
            <select
              aria-label="Filter documents by source"
              className="ml-2 max-w-xs rounded-lg border border-slate-300 bg-white px-2 py-1.5 text-ink"
              onChange={(event) => {
                setSourceId(event.target.value);
                setOffset(0);
              }}
              value={sourceId}
            >
              <option value="">All sources</option>
              {sources.map((source) => (
                <option key={source.id} value={source.id}>
                  {source.name}
                </option>
              ))}
            </select>
          </label>
        </div>
        {actionError && (
          <p className="mt-4 text-sm text-rose-700" role="alert">
            {actionError}
          </p>
        )}
        {loading ? (
          <p className="mt-6 text-sm text-muted">Loading documents…</p>
        ) : loadError ? (
          <div className="mt-6">
            <p className="text-sm text-rose-700" role="alert">
              {loadError}
            </p>
            <button
              className="mt-2 text-sm font-medium text-accent underline"
              onClick={() => void loadDocuments()}
              type="button"
            >
              Try again
            </button>
          </div>
        ) : documents.length === 0 ? (
          <p className="mt-6 text-sm text-muted">
            No documents match these filters.
          </p>
        ) : (
          <div className="mt-5 overflow-x-auto">
            <table className="w-full min-w-[42rem] text-left text-sm">
              <thead>
                <tr className="border-b border-slate-200 text-xs uppercase tracking-wide text-muted">
                  <th className="pb-3 pr-4 font-medium">Title</th>
                  <th className="pb-3 pr-4 font-medium">Source</th>
                  <th className="pb-3 pr-4 font-medium">Category</th>
                  <th className="pb-3 pr-4 font-medium">Retrieved</th>
                  <th className="pb-3 pr-4 font-medium">Chunks</th>
                  <th className="pb-3 pr-4 font-medium">Version</th>
                  <th className="pb-3 font-medium">Details</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {documents.map((document) => (
                  <tr key={document.id}>
                    <td className="py-3 pr-4 font-medium text-ink">
                      {document.title}
                    </td>
                    <td className="py-3 pr-4 text-muted">
                      {document.source_name ?? "One-time"}
                    </td>
                    <td className="py-3 pr-4 text-muted">
                      {categoryLabel(document.category)}
                    </td>
                    <td className="py-3 pr-4 text-muted">
                      {displayDate(document.retrieved_at)}
                    </td>
                    <td className="py-3 pr-4 text-muted">
                      {document.chunk_count}
                    </td>
                    <td className="py-3 pr-4 text-muted">{document.version}</td>
                    <td className="py-3">
                      <button
                        className="font-medium text-accent underline"
                        onClick={() => setSelectedId(document.id)}
                        type="button"
                      >
                        View
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        {!loading && !loadError && total > 20 && (
          <div className="mt-5 flex items-center justify-between border-t border-slate-100 pt-4">
            <p className="text-sm text-muted">
              Showing {offset + 1}–{Math.min(offset + documents.length, total)}{" "}
              of {total}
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

      {selectedId && (
        <section aria-label="Document details" className="panel">
          <div className="flex items-start justify-between gap-4">
            <div>
              <p className="text-xs font-semibold uppercase tracking-wide text-accent">
                Document detail
              </p>
              {detail && (
                <h2 className="mt-1 text-xl font-semibold">{detail.title}</h2>
              )}
            </div>
            <button
              className="rounded-md border border-slate-300 px-3 py-1.5 text-sm"
              onClick={() => setSelectedId(null)}
              type="button"
            >
              Close
            </button>
          </div>
          {detailLoading || detail?.id !== selectedId ? (
            <p className="mt-5 text-sm text-muted">Loading document…</p>
          ) : detailError ? (
            <p className="mt-5 text-sm text-rose-700" role="alert">
              {detailError}
            </p>
          ) : detail ? (
            <>
              <dl className="mt-5 grid gap-3 text-sm sm:grid-cols-2">
                <div>
                  <dt className="text-xs uppercase tracking-wide text-muted">
                    Source
                  </dt>
                  <dd className="mt-1">{detail.source_name ?? "One-time"}</dd>
                </div>
                <div>
                  <dt className="text-xs uppercase tracking-wide text-muted">
                    Category
                  </dt>
                  <dd className="mt-1">{categoryLabel(detail.category)}</dd>
                </div>
                <div>
                  <dt className="text-xs uppercase tracking-wide text-muted">
                    Retrieved
                  </dt>
                  <dd className="mt-1">{displayDate(detail.retrieved_at)}</dd>
                </div>
                <div>
                  <dt className="text-xs uppercase tracking-wide text-muted">
                    Version / chunks
                  </dt>
                  <dd className="mt-1">
                    {detail.version} / {detail.chunk_count}
                  </dd>
                </div>
                <div>
                  <dt className="text-xs uppercase tracking-wide text-muted">
                    Original URL
                  </dt>
                  <dd className="mt-1 break-all">
                    {safeExternalUrl(detail.original_url) ? (
                      <a
                        className="text-accent underline"
                        href={safeExternalUrl(detail.original_url) ?? undefined}
                        rel="noopener noreferrer"
                        target="_blank"
                      >
                        {detail.original_url}
                      </a>
                    ) : (
                      detail.original_url
                    )}
                  </dd>
                </div>
                <div>
                  <dt className="text-xs uppercase tracking-wide text-muted">
                    Canonical URL
                  </dt>
                  <dd className="mt-1 break-all">
                    {safeExternalUrl(detail.canonical_url) ? (
                      <a
                        className="text-accent underline"
                        href={
                          safeExternalUrl(detail.canonical_url) ?? undefined
                        }
                        rel="noopener noreferrer"
                        target="_blank"
                      >
                        {detail.canonical_url}
                      </a>
                    ) : (
                      (detail.canonical_url ?? "Not provided")
                    )}
                  </dd>
                </div>
              </dl>
              {detail.description && (
                <p className="mt-4 text-sm text-muted">{detail.description}</p>
              )}
              {detail.content_truncated && (
                <p className="mt-4 rounded-lg bg-amber-50 p-3 text-sm text-amber-800">
                  Stored content was truncated at the configured size limit.
                </p>
              )}
              <div className="mt-5">
                <h3 className="font-semibold text-ink">Extracted content</h3>
                <pre className="mt-2 max-h-[32rem] overflow-auto whitespace-pre-wrap break-words rounded-lg bg-slate-50 p-4 font-sans text-sm leading-6 text-ink">
                  {detail.content}
                </pre>
              </div>
              <div className="mt-6 border-t border-slate-100 pt-5">
                <div className="flex flex-wrap items-center justify-between gap-3">
                  <div>
                    <h3 className="font-semibold text-ink">Chunks</h3>
                    <p className="text-xs text-muted">
                      Chunk token counts are estimates.
                    </p>
                  </div>
                  {!chunksRequested && (
                    <button
                      className="rounded-lg border border-accent px-3 py-2 text-sm font-medium text-accent"
                      onClick={() => void loadChunks(0)}
                      type="button"
                    >
                      Load chunks
                    </button>
                  )}
                </div>
                {chunksLoading && (
                  <p className="mt-3 text-sm text-muted">Loading chunks…</p>
                )}
                {chunksError && (
                  <p className="mt-3 text-sm text-rose-700" role="alert">
                    {chunksError}
                  </p>
                )}
                {!chunksLoading &&
                  chunksRequested &&
                  chunks.length === 0 &&
                  !chunksError && (
                    <p className="mt-3 text-sm text-muted">
                      No chunks are available.
                    </p>
                  )}
                <ol className="mt-3 space-y-3">
                  {chunks.map((chunk) => (
                    <li
                      className="rounded-lg border border-slate-200 p-4"
                      key={chunk.id}
                    >
                      <div className="flex flex-wrap justify-between gap-2 text-xs text-muted">
                        <span>Chunk {chunk.chunk_index + 1}</span>
                        <span>
                          {chunk.start_offset}–{chunk.end_offset} ·{" "}
                          {chunk.char_count} chars · ~{chunk.token_estimate}{" "}
                          tokens
                        </span>
                      </div>
                      {chunk.heading_path && (
                        <p className="mt-1 text-xs font-medium text-accent">
                          {chunk.heading_path}
                        </p>
                      )}
                      <pre className="mt-2 whitespace-pre-wrap break-words font-sans text-sm">
                        {chunk.text}
                      </pre>
                    </li>
                  ))}
                </ol>
                {chunksRequested && chunkTotal > 20 && (
                  <div className="mt-4 flex justify-end gap-2">
                    <button
                      className="rounded-md border border-slate-300 px-3 py-1.5 text-sm disabled:opacity-50"
                      disabled={chunkOffset === 0 || chunksLoading}
                      onClick={() =>
                        void loadChunks(Math.max(0, chunkOffset - 20))
                      }
                      type="button"
                    >
                      Previous chunks
                    </button>
                    <button
                      className="rounded-md border border-slate-300 px-3 py-1.5 text-sm disabled:opacity-50"
                      disabled={chunkOffset + 20 >= chunkTotal || chunksLoading}
                      onClick={() => void loadChunks(chunkOffset + 20)}
                      type="button"
                    >
                      Next chunks
                    </button>
                  </div>
                )}
              </div>
              <div className="mt-6 border-t border-slate-100 pt-4">
                <div className="flex flex-wrap items-center gap-3">
                  <button
                    className="rounded-lg bg-accent px-3 py-2 text-sm font-medium text-white disabled:opacity-50"
                    disabled={indexingBusy}
                    onClick={() => void handleIndexDocument()}
                    type="button"
                  >
                    {indexingBusy ? "Starting indexing…" : "Index document"}
                  </button>
                  <button
                    className="rounded-lg border border-rose-300 px-3 py-2 text-sm font-medium text-rose-700"
                    onClick={() => setDeleteTarget(detail)}
                    type="button"
                  >
                    Delete document
                  </button>
                </div>
                {indexingMessage && (
                  <p className="mt-3 text-sm text-emerald-800" role="status">
                    {indexingMessage}
                  </p>
                )}
                {indexingError && (
                  <p className="mt-3 text-sm text-rose-700" role="alert">
                    {indexingError}
                  </p>
                )}
              </div>
            </>
          ) : null}
        </section>
      )}

      {deleteTarget && (
        <div
          aria-labelledby="delete-document-title"
          aria-modal="true"
          className="fixed inset-0 z-30 grid place-items-center bg-slate-950/40 p-4"
          role="dialog"
        >
          <div className="w-full max-w-md rounded-2xl bg-white p-6 shadow-xl">
            <h2
              className="text-lg font-semibold text-ink"
              id="delete-document-title"
            >
              Delete this document?
            </h2>
            <p className="mt-2 text-sm text-muted">
              The document and its chunks will be permanently removed.
            </p>
            <div className="mt-5 flex justify-end gap-2">
              <button
                className="rounded-lg border border-slate-300 px-3 py-2 text-sm"
                onClick={() => setDeleteTarget(null)}
                type="button"
              >
                Cancel
              </button>
              <button
                className="rounded-lg bg-rose-700 px-3 py-2 text-sm font-semibold text-white"
                onClick={() => void handleDelete()}
                type="button"
              >
                Confirm delete
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
