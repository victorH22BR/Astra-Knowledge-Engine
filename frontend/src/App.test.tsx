import {
  cleanup,
  fireEvent,
  render,
  screen,
  within,
} from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import App from "./App";

const healthyResponse = {
  status: "ok",
  version: "0.1.0",
  timestamp: "2026-01-01T12:00:00Z",
  services: {
    database: { status: "up" },
    qdrant: { status: "up" },
    ollama: { status: "up" },
  },
};

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("Astra dashboard", () => {
  it("renders the overview and healthy service indicator", async () => {
    vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify(healthyResponse), { status: 200 }),
    );
    render(<App />);
    expect(
      screen.getByRole("heading", { name: "Welcome to Astra" }),
    ).toBeInTheDocument();
    expect(
      await screen.findByText("All systems operational"),
    ).toBeInTheDocument();
    expect(screen.getByText("Qdrant vector store")).toBeInTheDocument();
    expect(screen.getByText("Ollama runtime")).toBeInTheDocument();
  });

  it("shows loading while the health request is pending", () => {
    vi.spyOn(globalThis, "fetch").mockReturnValue(new Promise(() => {}));
    render(<App />);
    expect(screen.getByText("Connecting to backend…")).toBeInTheDocument();
  });

  it("shows degraded service details", async () => {
    const degradedResponse = {
      ...healthyResponse,
      status: "degraded",
      services: {
        ...healthyResponse.services,
        qdrant: { status: "down", detail: "timeout" },
      },
    };
    vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify(degradedResponse), { status: 200 }),
    );
    render(<App />);
    expect(
      await screen.findByText("Some services need attention"),
    ).toBeInTheDocument();
    expect(screen.getByText("timeout")).toBeInTheDocument();
  });

  it("shows a clear backend unreachable state", async () => {
    vi.spyOn(globalThis, "fetch").mockRejectedValue(
      new TypeError("fetch failed"),
    );
    render(<App />);
    expect(await screen.findByText("Backend unreachable")).toBeInTheDocument();
  });

  it("keeps the explorer marked as a future page", () => {
    vi.spyOn(globalThis, "fetch").mockReturnValue(new Promise(() => {}));
    render(<App />);
    fireEvent.click(
      within(
        screen.getByRole("navigation", { name: "Primary navigation" }),
      ).getByRole("button", {
        name: "Knowledge Explorer",
      }),
    );
    expect(screen.getByText("Coming in a future phase.")).toBeInTheDocument();
  });
});
