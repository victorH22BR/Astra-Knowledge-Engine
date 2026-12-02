import { request } from "./knowledge";
import type {
  IndexingRun,
  IndexingRunAccepted,
  IndexingStatus,
  ReconcileReport,
} from "../types";

export function getIndexingStatus(signal?: AbortSignal) {
  return request<IndexingStatus>("/indexing/status", { signal });
}

export function indexDocument(documentId: string) {
  return request<IndexingRunAccepted>(
    `/indexing/documents/${encodeURIComponent(documentId)}`,
    { method: "POST" },
  );
}

export function indexBatch() {
  return request<IndexingRunAccepted>("/indexing/batch", { method: "POST" });
}

export function retryIndexing(resetAttempts: boolean) {
  return request<IndexingRunAccepted>("/indexing/retry", {
    method: "POST",
    body: JSON.stringify({ reset_attempts: resetAttempts }),
  });
}

export function getIndexingRun(runId: string, signal?: AbortSignal) {
  return request<IndexingRun>(`/indexing/runs/${encodeURIComponent(runId)}`, {
    signal,
  });
}

export function reconcileIndexing(dryRun: boolean) {
  return request<ReconcileReport>("/indexing/reconcile", {
    method: "POST",
    body: JSON.stringify({ dry_run: dryRun }),
  });
}
