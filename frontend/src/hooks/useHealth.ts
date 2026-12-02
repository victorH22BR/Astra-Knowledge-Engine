import { useEffect, useState } from "react";
import { fetchHealth } from "../api/health";
import type { HealthState } from "../types";

export type HealthViewState =
  | { kind: "loading" }
  | { kind: "ready"; health: HealthState }
  | { kind: "unreachable" };

export function useHealth(pollIntervalMs = 10_000): HealthViewState {
  const [state, setState] = useState<HealthViewState>({ kind: "loading" });

  useEffect(() => {
    let active = true;
    let timer: ReturnType<typeof setTimeout>;
    let controller: AbortController;

    const poll = async () => {
      controller = new AbortController();
      try {
        const health = await fetchHealth(controller.signal);
        if (active) setState({ kind: "ready", health });
      } catch {
        if (active) setState({ kind: "unreachable" });
      } finally {
        if (active) timer = setTimeout(poll, pollIntervalMs);
      }
    };

    void poll();
    return () => {
      active = false;
      controller?.abort();
      clearTimeout(timer);
    };
  }, [pollIntervalMs]);

  return state;
}
