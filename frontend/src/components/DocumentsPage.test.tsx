import { cleanup, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { Chunk, DocumentDetail, DocumentSummary, Source } from "../types";
import DocumentsPage from "./DocumentsPage";

const source: Source = {
  id: "source-1",
  name: "Official Docs",
  url: "https://docs.example.com/",
  host: "docs.example.com",
  description: null,
  category: "official_documentation",
  source_type: "web_page",
  enabled: true,
  created_at: "2026-01-01T00:00:00+00:00",
  updated_at: "2026-01-01T00:00:00+00:00",
  last_ingested_at: null,
  last_run_status: null,
  last_run_error_code: null,
};

const summary: DocumentSummary = {
  id: "document-1",
  source_id: source.id,
  source_name: source.name,
  original_url: "https://docs.example.com/guide",
  title: "Guide",
  description: "A useful guide",
  category: "official_documentation",
  retrieved_at: "2026-01-01T00:00:00+00:00",
  status: "ready",
  version: 1,
  chunk_count: 1,
  char_count: 60,
  content_truncated: false,
};

const detail: DocumentDetail = {
  ...summary,
  normalized_url: summary.original_url,
  final_url: summary.original_url,
  canonical_url: "javascript:alert(1)",
  published_at: null,
  content_hash: "hash",
  content: '<script>alert("x")</script><img src=x onerror=alert(1)> Plain text',
  created_at: summary.retrieved_at,
  updated_at: summary.retrieved_at,
};

const chunk: Chunk = {
  id: "chunk-1",
  document_id: summary.id,
  chunk_index: 0,
  text: "A safely extracted chunk.",
  char_count: 25,
  token_estimate: 7,
  heading_path: "Guide > Install",
  start_offset: 0,
  end_offset: 25,
  content_hash: "chunk-hash",
};

function jsonResponse(value: unknown, status = 200) {
  return new Response(JSON.stringify(value), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("DocumentsPage", () => {
  it("lists, filters, opens details, and loads chunks on demand", async () => {
    const user = userEvent.setup();
    const documentPage = { items: [summary], total: 1, limit: 20, offset: 0 };
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname === "/api/sources") {
        return jsonResponse({
          items: [source],
          total: 1,
          limit: 100,
          offset: 0,
        });
      }
      if (url.pathname === "/api/documents") return jsonResponse(documentPage);
      if (url.pathname === `/api/documents/${summary.id}`)
        return jsonResponse(detail);
      if (url.pathname === `/api/indexing/documents/${summary.id}`)
        return jsonResponse(
          { run_id: "index-run", selected_documents: 1 },
          202,
        );
      if (url.pathname.endsWith("/chunks")) {
        return jsonResponse({ items: [chunk], total: 1, limit: 20, offset: 0 });
      }
      throw new Error(`Unexpected request: ${url.pathname}`);
    });
    render(<DocumentsPage />);

    expect(await screen.findByText("Guide")).toBeInTheDocument();
    expect(screen.getAllByText("Official Docs").length).toBeGreaterThan(0);
    await user.selectOptions(
      screen.getByLabelText("Filter documents by category"),
      "official_documentation",
    );
    await user.type(screen.getByLabelText("Search document titles"), "Guide");
    await user.click(screen.getByRole("button", { name: "Search" }));

    await user.click(screen.getByRole("button", { name: "View" }));
    expect(await screen.findByText("Extracted content")).toBeInTheDocument();
    const extracted = screen.getByText((_, element) => {
      return (
        element?.tagName === "PRE" && element.textContent === detail.content
      );
    });
    expect(extracted).toBeInTheDocument();
    expect(screen.queryByRole("img")).not.toBeInTheDocument();
    expect(screen.getByText("javascript:alert(1)")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Index document" }));
    expect(
      await screen.findByText("Indexing run started: index-run"),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Load chunks" }),
    ).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Load chunks" }));
    expect(
      await screen.findByText("A safely extracted chunk."),
    ).toBeInTheDocument();
    expect(screen.getByText("Guide > Install")).toBeInTheDocument();
  });

  it("confirms document deletion and refreshes the list", async () => {
    const user = userEvent.setup();
    let remaining = true;
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname === "/api/sources") {
        return jsonResponse({
          items: [source],
          total: 1,
          limit: 100,
          offset: 0,
        });
      }
      if (url.pathname === "/api/documents" && init?.method !== "DELETE") {
        return jsonResponse({
          items: remaining ? [summary] : [],
          total: remaining ? 1 : 0,
          limit: 20,
          offset: 0,
        });
      }
      if (
        url.pathname === `/api/documents/${summary.id}` &&
        init?.method === "DELETE"
      ) {
        remaining = false;
        return new Response(null, { status: 204 });
      }
      if (url.pathname === `/api/documents/${summary.id}`)
        return jsonResponse(detail);
      throw new Error(`Unexpected request: ${url.pathname}`);
    });
    render(<DocumentsPage />);
    await user.click(await screen.findByRole("button", { name: "View" }));
    await screen.findByText("Extracted content");
    await user.click(screen.getByRole("button", { name: "Delete document" }));

    const dialog = screen.getByRole("dialog");
    await user.click(
      within(dialog).getByRole("button", { name: "Confirm delete" }),
    );

    expect(
      await screen.findByText("No documents match these filters."),
    ).toBeInTheDocument();
  });

  it("shows loading and empty states without inventing documents", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname === "/api/sources") {
        return jsonResponse({ items: [], total: 0, limit: 100, offset: 0 });
      }
      return jsonResponse({ items: [], total: 0, limit: 20, offset: 0 });
    });
    render(<DocumentsPage />);

    expect(
      await screen.findByText("No documents match these filters."),
    ).toBeInTheDocument();
    expect(screen.queryByText("Loading documents…")).not.toBeInTheDocument();
  });
});
