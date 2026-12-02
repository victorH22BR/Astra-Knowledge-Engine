import { useEffect, useState } from "react";
import { getIngestion } from "../api/knowledge";
import type { IngestionRun } from "../types";
import { errorLabel, runStatusLabel } from "./knowledgeLabels";

const terminal = new Set(["succeeded", "unchanged", "failed"]);

export default function IngestionTracker({
  initialRun,
  onTerminal,
}: {
  initialRun: IngestionRun;
  onTerminal?: () => void;
}) {
  const [run, setRun] = useState(initialRun);
  const [pollError, setPollError] = useState("");

  useEffect(() => {
    if (terminal.has(initialRun.status)) return;

    let active = true;
    let timer: ReturnType<typeof setTimeout>;
    const controller = new AbortController();
    const poll = async () => {
      try {
        const latest = await getIngestion(initialRun.id, controller.signal);
        if (!active) return;
        setRun(latest);
        setPollError("");
        if (terminal.has(latest.status)) {
          onTerminal?.();
          return;
        }
      } catch {
        if (active && !controller.signal.aborted) {
          setPollError("Could not refresh this run. Retrying shortly.");
        }
      }
      if (active) timer = setTimeout(poll, 1200);
    };
    timer = setTimeout(poll, 500);
    return () => {
      active = false;
      clearTimeout(timer);
      controller.abort();
    };
  }, [initialRun, onTerminal]);

  let message = `Ingestion ${runStatusLabel(run.status).toLowerCase()}.`;
  if (run.status === "succeeded") message = "Ingestion completed successfully.";
  if (run.status === "unchanged") {
    message = run.duplicate
      ? "This URL matches an existing document; no duplicate was created."
      : "The document is unchanged; no new chunks were created.";
  }
  if (run.status === "failed") message = errorLabel(run.error_code);

  return (
    <section aria-label="Ingestion status" className="panel border-accent/20">
      <div
        aria-live="polite"
        className="flex flex-wrap items-start justify-between gap-3"
      >
        <div>
          <p className="text-xs font-semibold uppercase tracking-wide text-accent">
            Ingestion status
          </p>
          <h3 className="mt-1 font-semibold text-ink">
            {runStatusLabel(run.status)}
          </h3>
          <p className="mt-1 text-sm text-muted">{message}</p>
          {pollError && (
            <p className="mt-2 text-sm text-amber-700">{pollError}</p>
          )}
          {run.error_message && run.status === "failed" && (
            <p className="mt-1 text-sm text-muted">{run.error_message}</p>
          )}
          {run.document_id && (
            <p className="mt-2 text-xs text-muted">
              Document ID: <span className="font-mono">{run.document_id}</span>
            </p>
          )}
        </div>
        <span className="rounded-full bg-slate-100 px-3 py-1 text-xs font-medium text-slate-700">
          {run.chunks_created} chunks created
        </span>
      </div>
    </section>
  );
}
