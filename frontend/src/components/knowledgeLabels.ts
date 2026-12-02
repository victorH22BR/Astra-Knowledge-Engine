import type { RunStatus, SourceCategory } from "../types";

export const categories: { value: SourceCategory; label: string }[] = [
  { value: "official_documentation", label: "Official documentation" },
  { value: "research_papers", label: "Research papers" },
  { value: "engineering_blogs", label: "Engineering blogs" },
  { value: "benchmarks", label: "Benchmarks" },
  { value: "technical_articles", label: "Technical articles" },
  { value: "other", label: "Other" },
];

export function categoryLabel(category: SourceCategory) {
  return categories.find((item) => item.value === category)?.label ?? "Other";
}

export function displayDate(value: string | null) {
  if (!value) return "Never";
  const date = new Date(value);
  return Number.isNaN(date.valueOf()) ? "Unknown" : date.toLocaleString();
}

export function isActiveRun(status: RunStatus | null) {
  return status === "pending" || status === "running";
}

export function runStatusLabel(status: RunStatus | null) {
  if (!status) return "Not ingested";
  return status.charAt(0).toUpperCase() + status.slice(1);
}

export function errorLabel(code: string | null) {
  if (!code) return "No error";
  const messages: Record<string, string> = {
    blocked_url: "The URL was blocked by the security checks.",
    invalid_url: "The URL is invalid.",
    dns_failure: "The host could not be resolved.",
    connect_failed: "A connection to the site could not be established.",
    timeout: "The site took too long to respond.",
    http_error: "The site returned an HTTP error.",
    too_many_redirects: "The site redirected too many times.",
    too_large: "The page exceeded the allowed size.",
    unsupported_content_type: "This page format is not supported.",
    extraction_empty: "No readable page content was found.",
    source_disabled: "Enable this source before ingesting it.",
    already_running: "An ingestion for this URL is already active.",
    interrupted: "The ingestion was interrupted.",
    internal_error: "The ingestion could not be completed.",
  };
  return messages[code] ?? "The ingestion failed.";
}
