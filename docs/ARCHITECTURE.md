# Architecture

## Components

- `backend/app/core` loads and validates environment configuration, configures JSON logs, and registers safe error responses.
- `backend/app/db` owns the SQLAlchemy engine and the minimal schema-version table.
- `backend/app/services/health.py` checks SQLite and external HTTP services independently.
- `backend/app/api` exposes the health contract.
- `frontend/src` provides the responsive navigation shell and the functional Overview page.
- Docker Compose runs Qdrant and the backend; the frontend is developed and built independently through Vite.

## Health request flow

1. The dashboard calls `GET /api/health` immediately and then every ten seconds.
2. The API runs SQLite's `SELECT 1` in a worker thread while Qdrant `/readyz` and Ollama `/api/version` are checked concurrently over HTTP.
3. Checks use a short timeout and reduce errors to safe messages; the endpoint returns HTTP 200 with `ok` or `degraded`.
4. The frontend shows service-level state or a clear backend-unreachable state. Polling is cancelled when the page unmounts.

## Decisions

- The backend uses synchronous SQLAlchemy for the small SQLite metadata operation and asynchronous HTTPX for network checks.
- Startup validates configured storage directories and initializes only a schema-version table. Qdrant and Ollama availability do not gate startup.
- Host paths are mapped to stable container paths in Compose; the backend container never receives or mounts the host's Ollama model directory.
- Published service ports bind to loopback. Qdrant storage uses a bind mount, not a named volume.

## Deferred

Crawling, source discovery, document ingestion, PDF parsing, embedding generation, RAG, chat, scheduling, accounts, authorization, plugins, and MCP are not implemented in Phase 0.
