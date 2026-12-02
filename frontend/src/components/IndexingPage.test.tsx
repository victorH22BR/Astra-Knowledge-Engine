import { cleanup, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { IndexingRun, IndexingStatus, ReconcileReport } from "../types";
import IndexingPage from "./IndexingPage";

const status: IndexingStatus = {
  total_eligible: 3,
  indexed: 1,
  pending: 1,
  outdated: 0,
  failed: 1,
  processing: 0,
  pending_cleanup: 2,
  cleanup_failures: 1,
  embedding_model: "nomic-embed-text",
  embedding_digest: "a".repeat(64),
  embedding_dimension: 768,
  active_collection: "astra_knowledge_nomic_embed_text_768_12345678",
  active_configuration_id: "b".repeat(64),
  embedding_configuration_changed: false,
  ollama_available: true,
  qdrant_available: true,
  last_error: { code: "ollama_timeout", message: "Ollama timed out safely." },
  service_error: null,
};

const run: IndexingRun = {
  id: "run-1",
  kind: "batch",
  status: "succeeded",
  configuration_id: "b".repeat(64),
  selected_documents: 2,
  generated_chunks: 2,
  reused_chunks: 1,
  skipped_chunks: 0,
  indexed_chunks: 3,
  failed_chunks: 0,
  reset_attempts_requested: false,
  error_code: null,
  error_message: null,
  created_at: "2026-01-01T00:00:00Z",
  started_at: "2026-01-01T00:00:00Z",
  finished_at: "2026-01-01T00:00:01Z",
  items: [],
};

const report: ReconcileReport = {
  run_id: "reconcile-1",
  dry_run: true,
  collections_checked: 1,
  points_checked: 8,
  orphaned_points: 1,
  stale_version_points: 2,
  missing_vectors: 1,
  registry_inconsistencies: [],
  repaired_points: 0,
  requeued_documents: 0,
};

function response(value: unknown, statusCode = 200) {
  return new Response(JSON.stringify(value), {
    status: statusCode,
    headers: { "Content-Type": "application/json" },
  });
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("IndexingPage", () => {
  it("shows status, starts a batch, and renders run progress", async () => {
    const user = userEvent.setup();
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname === "/api/indexing/status") return response(status);
      if (url.pathname === "/api/indexing/batch" && init?.method === "POST") {
        return response({ run_id: run.id, selected_documents: 2 }, 202);
      }
      if (url.pathname === `/api/indexing/runs/${run.id}`) return response(run);
      throw new Error(`Unexpected request: ${url.pathname}`);
    });

    render(<IndexingPage />);
    expect(await screen.findByText("nomic-embed-text")).toBeInTheDocument();
    expect(screen.getByText("Pending vector cleanup")).toBeInTheDocument();
    expect(screen.getByText(/Ollama timed out safely/)).toBeInTheDocument();
    await user.click(
      screen.getByRole("button", { name: "Start batch indexing" }),
    );
    expect(await screen.findByText("Run run-1: succeeded")).toBeInTheDocument();
    expect(screen.getByText(/3 indexed chunks/)).toBeInTheDocument();
  });

  it("confirms reset attempts and repairs while leaving dry-run as default", async () => {
    const user = userEvent.setup();
    const confirm = vi.spyOn(window, "confirm").mockReturnValue(true);
    const requests: Array<{ path: string; body: string }> = [];
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname === "/api/indexing/status") return response(status);
      if (url.pathname === "/api/indexing/retry") {
        requests.push({ path: url.pathname, body: String(init?.body) });
        return response({ run_id: run.id, selected_documents: 1 }, 202);
      }
      if (url.pathname === `/api/indexing/runs/${run.id}`) return response(run);
      if (url.pathname === "/api/indexing/reconcile") {
        const body = JSON.parse(String(init?.body)) as { dry_run: boolean };
        requests.push({ path: url.pathname, body: String(body.dry_run) });
        return response({ ...report, dry_run: body.dry_run });
      }
      throw new Error(`Unexpected request: ${url.pathname}`);
    });

    render(<IndexingPage />);
    await screen.findByText("nomic-embed-text");
    await user.click(
      screen.getByRole("checkbox", { name: "Reset attempts before retry" }),
    );
    await user.click(
      screen.getByRole("button", { name: "Retry failed operations" }),
    );
    expect(confirm).toHaveBeenCalledOnce();
    expect(requests[0]?.body).toContain('"reset_attempts":true');

    await user.click(
      screen.getByRole("button", { name: "Run dry-run reconciliation" }),
    );
    expect(await screen.findByText("Dry-run report")).toBeInTheDocument();
    expect(requests[1]?.body).toBe("true");

    await user.click(
      screen.getByRole("button", { name: "Repair reconciliation…" }),
    );
    expect(confirm).toHaveBeenCalledTimes(2);
    expect(await screen.findByText("Repair report")).toBeInTheDocument();
    expect(requests[2]?.body).toBe("false");
  });

  it("shows backend failures and loading state", async () => {
    vi.spyOn(globalThis, "fetch").mockRejectedValue(new Error("Offline"));
    render(<IndexingPage />);
    expect(await screen.findByRole("alert")).toHaveTextContent("Offline");
  });

  it("shows a loading state while the status request is pending", () => {
    vi.spyOn(globalThis, "fetch").mockReturnValue(new Promise(() => {}));
    render(<IndexingPage />);
    expect(screen.getByText("Loading indexing status…")).toBeInTheDocument();
  });
});
