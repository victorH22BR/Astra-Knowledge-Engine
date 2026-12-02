import type {
  ApiErrorBody,
  Chunk,
  DocumentDetail,
  DocumentSummary,
  IngestionRun,
  Page,
  Source,
  SourceCategory,
} from "../types";

const apiBaseUrl = import.meta.env.VITE_API_BASE_URL || "/api";
const apiRoot = apiBaseUrl.replace(/\/$/, "");

export class ApiError extends Error {
  code: string;
  existingRunId?: string;

  constructor(error: ApiErrorBody) {
    super(error.message);
    this.name = "ApiError";
    this.code = error.code;
    this.existingRunId = error.existing_run_id;
  }
}

export async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${apiRoot}${path}`, {
    ...init,
    headers: {
      Accept: "application/json",
      ...(init?.body ? { "Content-Type": "application/json" } : {}),
      ...init?.headers,
    },
  });
  if (!response.ok) {
    let payload: { error?: ApiErrorBody };
    try {
      payload = (await response.json()) as { error?: ApiErrorBody };
    } catch {
      throw new Error("The backend returned an unreadable error response.");
    }
    if (payload.error) {
      throw new ApiError(payload.error);
    }
    throw new Error("The backend returned an error.");
  }
  if (response.status === 204) {
    return undefined as T;
  }
  return (await response.json()) as T;
}

function queryString(
  values: Record<string, string | number | boolean | undefined>,
) {
  const query = new URLSearchParams();
  Object.entries(values).forEach(([key, value]) => {
    if (value !== undefined) query.set(key, String(value));
  });
  const serialized = query.toString();
  return serialized ? `?${serialized}` : "";
}

export type SourceInput = {
  name: string;
  url: string;
  description?: string;
  category: SourceCategory;
};

export type DocumentFilters = {
  category?: SourceCategory;
  source_id?: string;
  q?: string;
  limit?: number;
  offset?: number;
};

export function listSources(
  filters: {
    category?: SourceCategory;
    enabled?: boolean;
    limit?: number;
    offset?: number;
  } = {},
  signal?: AbortSignal,
) {
  return request<Page<Source>>(`/sources${queryString(filters)}`, { signal });
}

export function createSource(input: SourceInput) {
  return request<Source>("/sources", {
    method: "POST",
    body: JSON.stringify(input),
  });
}

export function updateSource(
  id: string,
  patch: Partial<Pick<Source, "name" | "description" | "category" | "enabled">>,
) {
  return request<Source>(`/sources/${encodeURIComponent(id)}`, {
    method: "PATCH",
    body: JSON.stringify(patch),
  });
}

export function deleteSource(id: string, deleteDocuments: boolean) {
  return request<void>(
    `/sources/${encodeURIComponent(id)}${queryString({ delete_documents: deleteDocuments })}`,
    { method: "DELETE" },
  );
}

export function ingestSource(id: string) {
  return request<IngestionRun>(`/sources/${encodeURIComponent(id)}/ingest`, {
    method: "POST",
  });
}

export function submitUrl(url: string, category: SourceCategory) {
  return request<IngestionRun>("/ingestions", {
    method: "POST",
    body: JSON.stringify({ url, category }),
  });
}

export function getIngestion(id: string, signal?: AbortSignal) {
  return request<IngestionRun>(`/ingestions/${encodeURIComponent(id)}`, {
    signal,
  });
}

export function listDocuments(
  filters: DocumentFilters = {},
  signal?: AbortSignal,
) {
  return request<Page<DocumentSummary>>(`/documents${queryString(filters)}`, {
    signal,
  });
}

export function getDocument(id: string, signal?: AbortSignal) {
  return request<DocumentDetail>(`/documents/${encodeURIComponent(id)}`, {
    signal,
  });
}

export function listChunks(
  id: string,
  limit = 20,
  offset = 0,
  signal?: AbortSignal,
) {
  return request<Page<Chunk>>(
    `/documents/${encodeURIComponent(id)}/chunks${queryString({ limit, offset })}`,
    { signal },
  );
}

export function deleteDocument(id: string) {
  return request<void>(`/documents/${encodeURIComponent(id)}`, {
    method: "DELETE",
  });
}
