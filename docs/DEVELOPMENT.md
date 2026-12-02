# Development

## Prerequisites

- Python 3.12 or newer and `uv`
- Node.js 20 or newer and npm
- Docker Compose v2 for container validation or execution
- Existing writable storage directories for local backend execution

## Local workflow

1. Create storage directories on your machine, or copy `.env.example` to a private env file and adjust every storage path.
2. Install dependencies with `make install`.
3. Start the API with `ASTRA_ENV_FILE=/absolute/path/to/your.env make dev-backend`.
4. In another terminal, run `make dev-frontend`.
5. Open the Vite URL (normally `http://localhost:5173`); its `/api` requests proxy to `127.0.0.1:8000`.

The backend reads only process variables unless `ASTRA_ENV_FILE` explicitly names an env file. It never searches for `.env` files.

## Tests and quality

- `make test` runs pytest and Vitest.
- `make lint` runs Ruff checks and formatting validation, ESLint, and Prettier validation.
- `make build` runs the strict TypeScript check and Vite production build.

Backend tests use per-test temporary directories and mock HTTP health requests; they do not depend on host NVMe paths or network services.

## Conventions

Keep configuration, database logic, API schemas, routes, and service checks separated. Reduce dependency errors to safe public details. Keep frontend API assumptions limited to the public health response. Do not add unimplemented future-phase features as stubs.

## Adding configuration

Add validated environment fields in `backend/app/core/config.py`, document them in `.env.example` and `docs/STORAGE.md`, and update Compose's explicit container mapping where applicable. Add configuration tests for invalid and valid values.
