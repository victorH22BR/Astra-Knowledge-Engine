export type ServiceState = {
  status: "up" | "down";
  detail?: string | null;
};

export type HealthState = {
  status: "ok" | "degraded";
  version: string;
  timestamp: string;
  services: {
    database: ServiceState;
    qdrant: ServiceState;
    ollama: ServiceState;
  };
};

export type SourceCategory =
  | "official_documentation"
  | "research_papers"
  | "engineering_blogs"
  | "benchmarks"
  | "technical_articles"
  | "other";

export type RunStatus =
  | "pending"
  | "running"
  | "succeeded"
  | "unchanged"
  | "failed";

export type Page<T> = {
  items: T[];
  total: number;
  limit: number;
  offset: number;
};

export type Source = {
  id: string;
  name: string;
  url: string;
  host: string;
  description: string | null;
  category: SourceCategory;
  source_type: "web_page";
  enabled: boolean;
  created_at: string;
  updated_at: string;
  last_ingested_at: string | null;
  last_run_status: RunStatus | null;
  last_run_error_code: string | null;
};

export type IngestionRun = {
  id: string;
  source_id: string | null;
  document_id: string | null;
  requested_url: string;
  status: RunStatus;
  error_code: string | null;
  error_message: string | null;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
  chunks_created: number;
  content_hash: string | null;
  previous_content_hash: string | null;
  duplicate: boolean;
};

export type DocumentSummary = {
  id: string;
  source_id: string | null;
  source_name: string | null;
  original_url: string;
  title: string;
  description: string | null;
  category: SourceCategory;
  retrieved_at: string;
  status: "ready" | "failed";
  version: number;
  chunk_count: number;
  char_count: number;
  content_truncated: boolean;
};

export type DocumentDetail = DocumentSummary & {
  normalized_url: string;
  final_url: string;
  canonical_url: string | null;
  published_at: string | null;
  content_hash: string;
  content: string;
  created_at: string;
  updated_at: string;
};

export type Chunk = {
  id: string;
  document_id: string;
  chunk_index: number;
  text: string;
  char_count: number;
  token_estimate: number;
  heading_path: string;
  start_offset: number;
  end_offset: number;
  content_hash: string;
};

export type ApiErrorBody = {
  code: string;
  message: string;
  request_id?: string;
  existing_run_id?: string;
};

export type IndexingRun = {
  id: string;
  kind: "document" | "batch" | "retry" | "reconcile";
  status: "pending" | "processing" | "succeeded" | "failed" | "interrupted";
  configuration_id: string | null;
  selected_documents: number;
  generated_chunks: number;
  reused_chunks: number;
  skipped_chunks: number;
  indexed_chunks: number;
  failed_chunks: number;
  reset_attempts_requested: boolean;
  error_code: string | null;
  error_message: string | null;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
  items: Array<{
    id: string;
    document_id: string;
    configuration_id: string | null;
    document_version: number;
    content_hash: string;
    status: string;
    attempt_number: number;
    error_code: string | null;
    error_message: string | null;
    created_at: string;
    started_at: string | null;
    finished_at: string | null;
  }>;
};

export type IndexingStatus = {
  total_eligible: number;
  indexed: number;
  pending: number;
  outdated: number;
  failed: number;
  processing: number;
  pending_cleanup: number;
  cleanup_failures: number;
  embedding_model: string | null;
  embedding_digest: string | null;
  embedding_dimension: number | null;
  active_collection: string | null;
  active_configuration_id: string | null;
  embedding_configuration_changed: boolean;
  ollama_available: boolean;
  qdrant_available: boolean;
  last_error: { code: string; message: string } | null;
  service_error: { code: string; message: string } | null;
};

export type IndexingRunAccepted = {
  run_id: string;
  selected_documents: number;
};

export type ReconcileReport = {
  run_id: string;
  dry_run: boolean;
  collections_checked: number;
  points_checked: number;
  orphaned_points: number;
  stale_version_points: number;
  missing_vectors: number;
  registry_inconsistencies: string[];
  repaired_points: number;
  requeued_documents: number;
};
