import {
  cleanup,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { Source } from "../types";
import SourcesPage from "./SourcesPage";

function makeSource(overrides: Partial<Source> = {}): Source {
  return {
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
    ...overrides,
  };
}

function page(items: Source[]) {
  return { items, total: items.length, limit: 20, offset: 0 };
}

function jsonResponse(value: unknown, status = 200) {
  return new Response(JSON.stringify(value), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function addSourceForm() {
  return within(
    screen
      .getByRole("heading", { name: "Add a source" })
      .closest("section") as HTMLElement,
  );
}

function oneTimeForm() {
  return within(
    screen
      .getByRole("heading", { name: "Ingest a URL" })
      .closest("section") as HTMLElement,
  );
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("SourcesPage", () => {
  it("lists sources and adds a validated source", async () => {
    const user = userEvent.setup();
    let sources: Source[] = [];
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname === "/api/sources" && init?.method === "POST") {
        const body = JSON.parse(String(init.body)) as {
          name: string;
          url: string;
          category: Source["category"];
        };
        const created = makeSource({
          id: "source-added",
          name: body.name,
          url: body.url,
          host: "new.example.org",
          category: body.category,
        });
        sources = [created];
        return jsonResponse(created, 201);
      }
      if (url.pathname === "/api/sources") return jsonResponse(page(sources));
      throw new Error(`Unexpected request: ${url.pathname}`);
    });

    render(<SourcesPage />);
    expect(
      await screen.findByText("No sources match these filters."),
    ).toBeInTheDocument();

    await user.type(
      addSourceForm().getByLabelText("Source name"),
      "Research notes",
    );
    await user.type(
      addSourceForm().getByLabelText("Public page URL"),
      "https://new.example.org/notes",
    );
    await user.selectOptions(
      addSourceForm().getByLabelText("Category"),
      "research_papers",
    );
    await user.click(screen.getByRole("button", { name: "Add source" }));

    expect(await screen.findByText("Research notes")).toBeInTheDocument();
    expect(screen.getByText("new.example.org")).toBeInTheDocument();
    expect(screen.getAllByText("Research papers").length).toBeGreaterThan(0);
  });

  it("shows a server-side validation error when adding a source fails", async () => {
    const user = userEvent.setup();
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname === "/api/sources" && init?.method === "POST") {
        return jsonResponse(
          { error: { code: "blocked_url", message: "URL is not allowed" } },
          422,
        );
      }
      return jsonResponse(page([]));
    });
    render(<SourcesPage />);

    await user.type(addSourceForm().getByLabelText("Source name"), "Private");
    await user.type(
      addSourceForm().getByLabelText("Public page URL"),
      "http://127.0.0.1/",
    );
    await user.click(screen.getByRole("button", { name: "Add source" }));

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "URL is not allowed",
    );
  });

  it("toggles a source and disables ingestion while a run is active", async () => {
    const user = userEvent.setup();
    let source = makeSource({ last_run_status: "running" });
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = new URL(String(input), "http://localhost");
      if (
        url.pathname === "/api/sources/source-1" &&
        init?.method === "PATCH"
      ) {
        const body = JSON.parse(String(init.body)) as { enabled: boolean };
        source = makeSource({ ...source, enabled: body.enabled });
        return jsonResponse(source);
      }
      if (url.pathname === "/api/sources") return jsonResponse(page([source]));
      throw new Error(`Unexpected request: ${url.pathname}`);
    });
    render(<SourcesPage />);

    const sourceRow = await screen.findByText("Official Docs");
    const row = sourceRow.closest("li");
    expect(row).not.toBeNull();
    expect(
      within(row as HTMLElement).getByRole("button", { name: "Ingest" }),
    ).toBeDisabled();
    await user.click(
      within(row as HTMLElement).getByRole("button", { name: "Disable" }),
    );
    expect(
      await within(row as HTMLElement).findByRole("button", { name: "Enable" }),
    ).toBeInTheDocument();
  });

  it("offers both safe source deletion choices in a confirmation dialog", async () => {
    const user = userEvent.setup();
    let sources = [makeSource()];
    let deleteUrl = "";
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = new URL(String(input), "http://localhost");
      if (
        url.pathname === "/api/sources/source-1" &&
        init?.method === "DELETE"
      ) {
        deleteUrl = url.href;
        sources = [];
        return new Response(null, { status: 204 });
      }
      if (url.pathname === "/api/sources") return jsonResponse(page(sources));
      throw new Error(`Unexpected request: ${url.pathname}`);
    });
    render(<SourcesPage />);
    const row = (await screen.findByText("Official Docs")).closest("li");
    expect(row).not.toBeNull();
    await user.click(
      within(row as HTMLElement).getByRole("button", { name: "Delete" }),
    );

    const dialog = screen.getByRole("dialog");
    expect(
      within(dialog).getByText("Delete source, keep documents"),
    ).toBeInTheDocument();
    expect(
      within(dialog).getByText("Delete source and documents"),
    ).toBeInTheDocument();
    await user.click(
      within(dialog).getByRole("button", {
        name: "Delete source, keep documents",
      }),
    );

    await waitFor(() => expect(deleteUrl).toContain("delete_documents=false"));
    expect(
      await screen.findByText("No sources match these filters."),
    ).toBeInTheDocument();
  });

  it("tracks a 409 response using the existing run id", async () => {
    const user = userEvent.setup();
    const run = {
      id: "existing-run",
      source_id: null,
      document_id: null,
      requested_url: "https://docs.example.com/page",
      status: "running" as const,
      error_code: null,
      error_message: null,
      created_at: "2026-01-01T00:00:00+00:00",
      started_at: "2026-01-01T00:00:01+00:00",
      finished_at: null,
      chunks_created: 0,
      content_hash: null,
      previous_content_hash: null,
      duplicate: false,
    };
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname === "/api/sources") return jsonResponse(page([]));
      if (url.pathname === "/api/ingestions" && init?.method === "POST") {
        return jsonResponse(
          {
            error: {
              code: "already_running",
              message: "Already running",
              existing_run_id: run.id,
            },
          },
          409,
        );
      }
      if (url.pathname === `/api/ingestions/${run.id}`)
        return jsonResponse(run);
      throw new Error(`Unexpected request: ${url.pathname}`);
    });
    render(<SourcesPage />);

    await user.type(
      oneTimeForm().getByLabelText("URL"),
      "https://docs.example.com/page",
    );
    await user.click(screen.getByRole("button", { name: "Ingest URL" }));

    expect(
      await screen.findByRole("region", { name: "Ingestion status" }),
    ).toBeInTheDocument();
    expect(
      screen.getByText(
        "This URL already has an active run. Tracking that run.",
      ),
    ).toBeInTheDocument();
    expect(screen.getByText("Running")).toBeInTheDocument();
  });

  it("polls until an unchanged duplicate reaches its terminal state", async () => {
    const user = userEvent.setup();
    const run = {
      id: "polled-run",
      source_id: null,
      document_id: "document-1",
      requested_url: "https://docs.example.com/page",
      status: "pending" as const,
      error_code: null,
      error_message: null,
      created_at: "2026-01-01T00:00:00+00:00",
      started_at: null,
      finished_at: null,
      chunks_created: 0,
      content_hash: null,
      previous_content_hash: null,
      duplicate: false,
    };
    const states = [
      { ...run, status: "running" as const, started_at: run.created_at },
      {
        ...run,
        status: "unchanged" as const,
        duplicate: true,
        finished_at: run.created_at,
      },
    ];
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname === "/api/sources") return jsonResponse(page([]));
      if (url.pathname === "/api/ingestions" && init?.method === "POST") {
        return jsonResponse(run, 202);
      }
      if (url.pathname === `/api/ingestions/${run.id}`) {
        return jsonResponse(states.shift() ?? states.at(-1));
      }
      throw new Error(`Unexpected request: ${url.pathname}`);
    });
    render(<SourcesPage />);
    await user.type(
      oneTimeForm().getByLabelText("URL"),
      "https://docs.example.com/page",
    );
    await user.click(screen.getByRole("button", { name: "Ingest URL" }));

    expect(await screen.findByText("Pending")).toBeInTheDocument();
    expect(await screen.findByText("Running")).toBeInTheDocument();
    expect(
      await screen.findByText(
        "This URL matches an existing document; no duplicate was created.",
        {},
        { timeout: 3000 },
      ),
    ).toBeInTheDocument();
  });

  it("prevents duplicate form submissions while the request is in flight", async () => {
    const user = userEvent.setup();
    let postCount = 0;
    let finishPost: ((response: Response) => void) | undefined;
    const pendingPost = new Promise<Response>((resolve) => {
      finishPost = resolve;
    });
    const run = {
      id: "pending",
      source_id: null,
      document_id: null,
      requested_url: "https://docs.example.com/page",
      status: "pending" as const,
      error_code: null,
      error_message: null,
      created_at: "2026-01-01T00:00:00+00:00",
      started_at: null,
      finished_at: null,
      chunks_created: 0,
      content_hash: null,
      previous_content_hash: null,
      duplicate: false,
    };
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname === "/api/sources") return jsonResponse(page([]));
      if (url.pathname === "/api/ingestions" && init?.method === "POST") {
        postCount += 1;
        return pendingPost;
      }
      return jsonResponse(run);
    });
    render(<SourcesPage />);
    await user.type(
      oneTimeForm().getByLabelText("URL"),
      "https://docs.example.com/page",
    );
    const submit = screen.getByRole("button", { name: "Ingest URL" });
    await user.click(submit);
    await waitFor(() => expect(submit).toBeDisabled());
    await user.click(submit);
    expect(postCount).toBe(1);

    finishPost?.(jsonResponse(run, 202));
    expect(await screen.findByText("Pending")).toBeInTheDocument();
  });

  it("maps failed run status to a human-readable message", async () => {
    const user = userEvent.setup();
    const run = {
      id: "failed-run",
      source_id: null,
      document_id: null,
      requested_url: "https://docs.example.com/page",
      status: "pending" as const,
      error_code: null,
      error_message: null,
      created_at: "2026-01-01T00:00:00+00:00",
      started_at: null,
      finished_at: null,
      chunks_created: 0,
      content_hash: null,
      previous_content_hash: null,
      duplicate: false,
    };
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname === "/api/sources") return jsonResponse(page([]));
      if (url.pathname === "/api/ingestions" && init?.method === "POST") {
        return jsonResponse(run, 202);
      }
      return jsonResponse({
        ...run,
        status: "failed",
        error_code: "too_large",
        error_message: "The response exceeds the configured size limit",
      });
    });
    render(<SourcesPage />);
    await user.type(
      oneTimeForm().getByLabelText("URL"),
      "https://docs.example.com/page",
    );
    await user.click(screen.getByRole("button", { name: "Ingest URL" }));

    expect(
      await screen.findByText("The page exceeded the allowed size."),
    ).toBeInTheDocument();
  });
});
