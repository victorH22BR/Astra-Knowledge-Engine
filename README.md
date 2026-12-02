# Astra Knowledge Engine

Astra is a local-first foundation for a private knowledge platform. Phase 0 provides a FastAPI health API, a SQLite metadata database, a responsive dashboard shell, and local Docker Compose services for Qdrant and the backend.

Only Overview and dependency health are functional. Other navigation destinations are clearly marked as coming in a future phase. Crawling, ingestion, embeddings, RAG, AI chat, authentication, and scheduling are out of scope.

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

The API health check is at `http://127.0.0.1:8000/api/health`. SQLite is initialized in `DATABASE_DIR`; Qdrant and Ollama are optional runtime dependencies and do not prevent backend startup.

## Docker

Set the storage variables in your private `/mnt/jogos/AI/.env` and ensure the backend bind-mount directories are writable by the configured container UID/GID. The backend defaults to non-root UID/GID `1000:1000`; override `ASTRA_UID` and `ASTRA_GID` in the Compose env file when your host account uses different IDs. Astra does not change host ownership or permissions. Start services with:

```sh
docker compose --env-file /mnt/jogos/AI/.env up --build -d
```

Inspect the resolved configuration without starting services:

```sh
docker compose --env-file .env.example config
```

Qdrant is available only on `127.0.0.1:6333`, and the backend only on `127.0.0.1:8000`. Qdrant persists through a host bind mount at `QDRANT_STORAGE`. The backend reaches host Ollama through the Astra bridge gateway `172.21.0.1:11434`; configure the Ollama systemd listener as documented in [docs/OLLAMA_DOCKER.md](docs/OLLAMA_DOCKER.md). Model files are never mounted. Shut down with `docker compose --env-file /mnt/jogos/AI/.env down`.

## Tests, lint, and build

```sh
make test
make lint
make build
```

Backend tests use temporary directories and mock external HTTP calls. Frontend tests run in Vitest and React Testing Library.

## Repository layout

```text
backend/app/       FastAPI app, configuration, database, health services, API schemas
backend/tests/     pytest coverage
frontend/src/      React dashboard, health polling, and UI tests
docs/              Architecture, development, and storage guides
docker-compose.yml Qdrant and backend bind mounts, health checks, local-only ports
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/DEVELOPMENT.md](docs/DEVELOPMENT.md), and [docs/STORAGE.md](docs/STORAGE.md).