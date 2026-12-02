# Storage

## Environment variables

| Variable                      | Use                                                                 | Container mapping                                           |
| ----------------------------- | ------------------------------------------------------------------- | ----------------------------------------------------------- |
| `ASTRA_AI_HOME`               | Host's Astra root; validated by local backend                       | `/app/data` in backend                                      |
| `OLLAMA_HOST`                 | Host Ollama HTTP API URL                                            | Set by the host Ollama systemd drop-in; backend uses mapped host gateway |
| `OLLAMA_MODELS`               | Ollama-managed models directory; read-only validation only when set | Never mounted in Astra containers                           |
| `OLLAMA_MODEL`                | Future default generation model                                     | Not used in Phase 0                                         |
| `OLLAMA_EMBEDDING_MODEL`      | Future default embedding model                                      | Not used in Phase 0                                         |
| `KNOWLEDGE_DIR`               | Knowledge storage location                                          | `/app/data/knowledge`                                       |
| `DOCUMENTS_DIR`               | Documents location reserved for later ingestion                     | `/app/data/documents`                                       |
| `QDRANT_STORAGE`              | Qdrant's persistent host data location                              | `/qdrant/storage` in Qdrant only                            |
| `DATABASE_DIR`                | SQLite database location                                            | `/app/data/database`                                        |
| `LOG_DIR`                     | Structured application logs                                         | `/app/data/logs`                                            |
| `CACHE_DIR`                   | Future application cache                                            | `/app/data/cache`                                           |
| `BACKUP_DIR`                  | Reserved for future backups                                         | `/app/data/backups`                                         |
| `ASTRA_CORS_ALLOWED_ORIGINS`  | Comma-separated explicit browser origins                            | Passed through to backend                                   |
| `ASTRA_QDRANT_URL`            | Optional Qdrant HTTP URL override                                   | `http://qdrant:6333` in Compose                             |
| `ASTRA_OLLAMA_URL`            | Optional Ollama HTTP URL override                                   | `http://host.docker.internal:11434` mapped to `172.21.0.1` in Compose |
| `ASTRA_ENV_FILE`              | Explicit env file for non-Docker backend configuration              | Not needed in Compose                                       |
| `ASTRA_UID`, `ASTRA_GID`      | Backend's non-root numeric user/group; both default to `1000`       | Compose `user` and Docker build args                        |
| `BACKEND_PORT`, `QDRANT_PORT` | Optional loopback-published host ports                              | Container ports remain fixed                                |
| `VITE_API_BASE_URL`           | Frontend API path/base URL                                          | Vite build/dev setting                                      |

The backend validates that its configured storage directories exist, are absolute and readable, and are writable where Astra stores data. It does not create missing host directories. `OLLAMA_MODELS` is checked for readability only when provided and is never written to.

## Host and container paths

The host `.env` values are bind-mount sources. Compose maps the paths listed above into `/app/data/...` and `/qdrant/storage`; Python code inside the container uses only the container destinations. Ollama's model directory is deliberately not mounted.

For another machine, make directories yourself, copy `.env.example` outside the repository to a private env file, and set each directory variable to an existing absolute path. Never point `OLLAMA_MODELS` at an Astra write location.

## Env-file loading

For backend development, set `ASTRA_ENV_FILE=/absolute/path/to/private.env`; absent this variable, only process environment variables are read. Compose reads its interpolation values from the supplied `--env-file` and passes explicit container paths to the backend.

## Permissions and backups

The backend runs as a non-root user and defaults to UID/GID `1000:1000`, matching the confirmed host account for this setup. Compose passes the same configurable `ASTRA_UID`/`ASTRA_GID` values to the image build and container runtime so the application files and backend process use consistent IDs. For a different host account, set both variables in the Compose env file to IDs that already have access to the bind-mounted directories.

The application does not recursively change host directory ownership or permissions. Ensure the configured IDs can read and write `KNOWLEDGE_DIR`, `DOCUMENTS_DIR`, `DATABASE_DIR`, `LOG_DIR`, `CACHE_DIR`, and `BACKUP_DIR` before starting. Do not use world-writable permissions or change permissions of the Ollama models directory.

See [OLLAMA_DOCKER.md](OLLAMA_DOCKER.md) for the Linux host bridge mapping, required Ollama systemd listener address, and connectivity test.

Backups are not implemented in Phase 0. Back up the SQLite database and Qdrant storage using service-appropriate, consistent snapshots; no backup process is included.
