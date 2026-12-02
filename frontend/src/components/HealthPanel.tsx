import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  CircleHelp,
  RefreshCw,
} from "lucide-react";
import { useHealth } from "../hooks/useHealth";
import type { ServiceState } from "../types";

const services = [
  { key: "database", label: "Application database" },
  { key: "qdrant", label: "Qdrant vector store" },
  { key: "ollama", label: "Ollama runtime" },
] as const;

function ServiceRow({
  label,
  service,
}: {
  label: string;
  service: ServiceState;
}) {
  const healthy = service.status === "up";
  return (
    <li className="flex items-center justify-between gap-4 border-t border-slate-100 py-4">
      <div className="flex items-center gap-3">
        <span
          aria-label={healthy ? "Service available" : "Service unavailable"}
          className={`h-2.5 w-2.5 rounded-full ${healthy ? "bg-emerald-500" : "bg-rose-500"}`}
        />
        <span className="text-sm font-medium text-ink">{label}</span>
      </div>
      <span
        className={`text-sm ${healthy ? "text-emerald-700" : "text-rose-700"}`}
      >
        {healthy ? "Available" : service.detail || "Unavailable"}
      </span>
    </li>
  );
}

export default function HealthPanel() {
  const state = useHealth();

  if (state.kind === "loading") {
    return (
      <section aria-label="Backend health" className="panel">
        <div className="flex items-center gap-3 text-muted">
          <RefreshCw aria-hidden="true" className="h-5 w-5 animate-spin" />
          <p>Connecting to backend…</p>
        </div>
      </section>
    );
  }

  if (state.kind === "unreachable") {
    return (
      <section aria-label="Backend health" className="panel">
        <div className="flex items-start gap-3">
          <AlertTriangle
            aria-hidden="true"
            className="mt-0.5 h-5 w-5 text-amber-600"
          />
          <div>
            <h2 className="font-semibold text-ink">Backend unreachable</h2>
            <p className="mt-1 text-sm text-muted">
              The health endpoint could not be reached. Check that the backend
              is running.
            </p>
          </div>
        </div>
      </section>
    );
  }

  const { health } = state;
  const isHealthy = health.status === "ok";
  return (
    <section aria-label="Backend health" className="panel">
      <div className="flex flex-wrap items-start justify-between gap-4 pb-5">
        <div className="flex items-start gap-3">
          {isHealthy ? (
            <CheckCircle2
              aria-hidden="true"
              className="mt-0.5 h-5 w-5 text-emerald-600"
            />
          ) : (
            <CircleHelp
              aria-hidden="true"
              className="mt-0.5 h-5 w-5 text-amber-600"
            />
          )}
          <div>
            <h2 className="font-semibold text-ink">
              {isHealthy
                ? "All systems operational"
                : "Some services need attention"}
            </h2>
            <p className="mt-1 text-sm text-muted">
              {isHealthy
                ? "Astra is ready."
                : "Astra is running with reduced service availability."}
            </p>
          </div>
        </div>
        <span className="inline-flex items-center gap-2 rounded-full bg-slate-100 px-3 py-1 text-xs font-medium text-slate-600">
          <Activity aria-hidden="true" className="h-3.5 w-3.5" />
          Version {health.version}
        </span>
      </div>
      <ul>
        {services.map(({ key, label }) => (
          <ServiceRow key={key} label={label} service={health.services[key]} />
        ))}
      </ul>
    </section>
  );
}
