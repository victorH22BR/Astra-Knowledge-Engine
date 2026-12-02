# Storage

## Environment variables

| Variable                              | Use                                                                     | Container mapping                                                        |
| ------------------------------------- | ----------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| `ASTRA_AI_HOME`                       | Host's Astra root; validated by local backend                           | `/app/data` in backend                                                   |
| `OLLAMA_HOST`                         | Host Ollama HTTP API URL                                                | Set by the host Ollama systemd drop-in; backend uses mapped host gateway |
| `OLLAMA_MODELS`                       | Ollama-managed models directory; read-only validation only when set     | Never mounted in Astra containers                                        |
| `OLLAMA_MODEL`                        | Default generation model (`qwen3.5:9b`) for future assistant features   | Not used for embeddings                                                  |
| `ASTRA_EMBEDDING_MODEL`               | Dedicated indexing model (default `nomic-embed-text`)                   | Passed through to backend                                                |
| `KNOWLEDGE_DIR`                       | Knowledge storage location                                              | `/app/data/knowledge`                                                    |
| `DOCUMENTS_DIR`                       | Configured documents directory (ingestion stores text in SQLite)        | `/app/data/documents`                                                    |
| `QDRANT_STORAGE`                      | Qdrant's persistent host data location                                  | `/qdrant/storage` in Qdrant only                                         |
| `DATABASE_DIR`                        | SQLite database location                                                | `/app/data/database`                                                     |
| `LOG_DIR`                             | Structured application logs                                             | `/app/data/logs`                                                         |
| `CACHE_DIR`                           | Future application cache                                                | `/app/data/cache`                                                        |
| `BACKUP_DIR`                          | Reserved for future backups                                             | `/app/data/backups`                                                      |
| `ASTRA_CORS_ALLOWED_ORIGINS`          | Comma-separated explicit browser origins                                | Passed through to backend                                                |
| `ASTRA_FETCH_CONNECT_TIMEOUT_SECONDS` | Upstream connection timeout (default 3; maximum 30)                     | Passed through to backend                                                |
| `ASTRA_FETCH_TOTAL_TIMEOUT_SECONDS`   | Total upstream fetch timeout (default 20; maximum 120)                  | Passed through to backend                                                |
| `ASTRA_MAX_RESPONSE_BYTES`            | Maximum decompressed response size (default 5,000,000; max 50,000,000)  | Passed through to backend                                                |
| `ASTRA_MAX_REDIRECTS`                 | Redirect limit (default 5; maximum 10)                                  | Passed through to backend                                                |
| `ASTRA_ALLOWED_PORTS`                 | Comma-separated upstream HTTP port allowlist (default `80,443`)         | Passed through to backend                                                |
| `ASTRA_INGESTION_USER_AGENT`          | Fixed outbound fetch User-Agent                                         | Passed through to backend                                                |
| `ASTRA_INGESTION_CONCURRENCY`         | Maximum active ingestions (default 2; maximum 16)                       | Passed through to backend                                                |
| `ASTRA_MAX_URL_LENGTH`                | Maximum submitted URL length (default 2,048; maximum 8,192)             | Passed through to backend                                                |
| `ASTRA_CHUNK_SIZE`                    | Chunk target size in characters (default 1,200; maximum 20,000)         | Passed through to backend                                                |
| `ASTRA_CHUNK_OVERLAP`                 | Chunk overlap in characters (default 150; less than chunk size)         | Passed through to backend                                                |
| `ASTRA_MAX_CONTENT_CHARS`             | Maximum normalized document content (default 2,000,000; max 20,000,000) | Passed through to backend                                                |
| `ASTRA_INDEXING_CONCURRENCY`          | Active indexing runs (default 1; maximum 8)                             | Passed through to backend                                                |
| `ASTRA_EMBEDDING_BATCH_SIZE`          | Chunks per Ollama embed call (default 4; maximum 32)                    | Passed through to backend                                                |
| `ASTRA_EMBEDDING_TIMEOUT_SECONDS`     | Ollama embedding request timeout (default 180; maximum 600)             | Passed through to backend                                                |
| `ASTRA_QDRANT_TIMEOUT_SECONDS`        | Qdrant SDK request timeout (default 10; maximum 120)                    | Passed through to backend                                                |
| `ASTRA_INDEXING_MAX_DOCUMENTS`        | Documents selected per batch/retry run (default 25; maximum 500)        | Passed through to backend                                                |
| `ASTRA_INDEXING_MAX_ATTEMPTS`         | Attempts for one document/configuration (default 3; maximum 10)         | Passed through to backend                                                |
| `ASTRA_INDEXING_STATUS_CACHE_SECONDS` | Model and status cache lifetime (default 5; maximum 60)                 | Passed through to backend                                                |
| `ASTRA_INDEXING_CLEANUP_INTERVAL_SECONDS` | Vector deletion outbox retry interval (default 5; maximum 300)       | Passed through to backend                                                |
| `REQUEST_TIMEOUT_SECONDS`             | Health-check timeout (default 2; maximum 10)                            | Backend process setting                                                  |
| `ASTRA_QDRANT_URL`                    | Optional Qdrant HTTP URL override                                       | `http://qdrant:6333` in Compose                                          |
| `ASTRA_OLLAMA_URL`                    | Optional Ollama HTTP URL override                                       | `http://host.docker.internal:11434` mapped to `172.21.0.1` in Compose    |
| `ASTRA_ENV_FILE`                      | Explicit env file for non-Docker backend configuration                  | Not needed in Compose                                                    |
| `ASTRA_UID`, `ASTRA_GID`              | Backend's non-root numeric user/group; both default to `1000`           | Compose `user` and Docker build args                                     |
| `BACKEND_PORT`, `QDRANT_PORT`         | Optional loopback-published host ports                                  | Container ports remain fixed                                             |
| `VITE_API_BASE_URL`                   | Frontend API path/base URL                                              | Vite build/dev setting                                                   |

The backend validates that its configured storage directories exist, are absolute and readable, and are writable where Astra stores data. It does not create missing host directories. `OLLAMA_MODELS` is checked for readability only when provided and is never written to or mounted. Phase 1 stores extracted text and chunks in SQLite; Phase 2A stores derived vectors in Qdrant.

## Host and container paths

The host `.env` values are bind-mount sources. Compose maps the paths listed above into `/app/data/...` and `/qdrant/storage`; Python code inside the container uses only the container destinations. Ollama's model directory is deliberately not mounted.

For another machine, make directories yourself, copy `.env.example` outside the repository to a private env file, and set each directory variable to an existing absolute path. Never point `OLLAMA_MODELS` at an Astra write location.

## Env-file loading

For backend development, set `ASTRA_ENV_FILE=/absolute/path/to/private.env`; absent this variable, only process environment variables are read. Compose reads its interpolation values from the supplied `--env-file` and passes explicit container paths to the backend.

## Permissions and backups

The backend runs as a non-root user and defaults to UID/GID `1000:1000`, matching the confirmed host account for this setup. Compose passes the same configurable `ASTRA_UID`/`ASTRA_GID` values to the image build and container runtime so the application files and backend process use consistent IDs. For a different host account, set both variables in the Compose env file to IDs that already have access to the bind-mounted directories.

The application does not recursively change host directory ownership or permissions. Ensure the configured IDs can read and write `KNOWLEDGE_DIR`, `DOCUMENTS_DIR`, `DATABASE_DIR`, `LOG_DIR`, `CACHE_DIR`, and `BACKUP_DIR` before starting. Do not use world-writable permissions or change permissions of the Ollama models directory.

See [OLLAMA_DOCKER.md](OLLAMA_DOCKER.md) for the Linux host bridge mapping, required Ollama systemd listener address, and connectivity test.

Backups are not implemented. Back up the SQLite database and Qdrant storage using service-appropriate, consistent snapshots; no backup process is included. For URL-fetch and SSRF controls, see [INGESTION.md](INGESTION.md).
