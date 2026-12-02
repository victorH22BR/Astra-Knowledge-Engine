import type { HealthState } from "../types";

const apiBaseUrl = import.meta.env.VITE_API_BASE_URL || "/api";

export async function fetchHealth(signal?: AbortSignal): Promise<HealthState> {
  const response = await fetch(`${apiBaseUrl.replace(/\/$/, "")}/health`, {
    headers: { Accept: "application/json" },
    signal,
  });
  if (!response.ok) {
    throw new Error("The backend returned an error.");
  }
  return (await response.json()) as HealthState;
}
