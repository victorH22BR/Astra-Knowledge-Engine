# Astra Knowledge Engine

Astra is a local-first knowledge platform. Phase 0 provides the FastAPI service, SQLite, health monitoring, and the dashboard shell. Phase 1 adds explicit public-web-page ingestion: register sources or submit one-time URLs, then review extracted documents and their deterministic chunks in the dashboard.

Ingestion does not crawl links. Embeddings, Qdrant indexing, semantic search, chat, and other Phase 2 features are not implemented. Overview continues to show service health; AI Assistant, Settings, and other unimplemented destinations remain marked as coming in a future phase.

## Requirements

- Python 3.12+ and [uv](https://docs.astral.sh/uv/)
- Node.js 20+ and npm
- Docker Engine with Compose v2 (optional)

## Local setup

1. Create the storage directories you intend to use. The backend does not create missing data directories.
2. Copy `.env.example` to an env file outside this repository. Change paths to existing absolute directories on your machine.
3. Install locked dependencies:

   ```sh
   make install
   ```

4. Start the backend, explicitly pointing it to your env file:

   ```sh
   ASTRA_ENV_FILE=/absolute/path/to/astra.env make dev-backend
   ```

5. In another terminal, start the frontend:

   ```sh
   make dev-frontend
   ```

6. Open `http://localhost:5173`. Vite proxies `/api` to the backend at `http://127.0.0.1:8000`.

The health check is at `http://127.0.0.1:8000/api/health`. SQLite migrations run at startup. Qdrant and Ollama remain optional runtime dependencies and do not gate backend startup.

## Docker

Set the storage variables in your private env file and ensure the backend bind-mount directories are writable by the configured container UID/GID. Start services with:

```sh
docker compose --env-file /absolute/path/to/astra.env up --build -d
```

Inspect the resolved configuration without starting services:

```sh
docker compose --env-file .env.example config
```

Qdrant and the backend publish only on loopback. Qdrant is retained for later RAG integration; Phase 1 does not generate embeddings or index chunks.

## Tests, lint, and build

```sh
make test
make lint
make build
```

Backend ingestion tests use temporary SQLite databases, injected DNS resolvers and HTTP transports, and local HTML fixtures. They do not use the network or `/mnt/jogos`.

## Documentation and layout

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/DEVELOPMENT.md](docs/DEVELOPMENT.md), [docs/STORAGE.md](docs/STORAGE.md), and [docs/INGESTION.md](docs/INGESTION.md).

```text
backend/app/       FastAPI app, configuration, database, API, and ingestion services
backend/migrations/ Alembic migrations for the SQLite schema
backend/tests/     pytest coverage and HTML fixtures
frontend/src/      React dashboard, knowledge pages, and UI tests
docs/              Architecture, development, storage, and ingestion guides
```
