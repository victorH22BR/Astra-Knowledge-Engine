FROM python:3.12.9-slim-bookworm AS builder

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
WORKDIR /build
COPY --from=ghcr.io/astral-sh/uv:0.6.14 /uv /uvx /bin/
COPY pyproject.toml uv.lock ./
RUN uv export --locked --no-dev --no-emit-project --format requirements-txt --output-file requirements.txt
RUN uv pip install --system --no-cache -r requirements.txt
COPY app ./app
COPY migrations ./migrations

FROM python:3.12.9-slim-bookworm
ARG ASTRA_UID=1000
ARG ASTRA_GID=1000
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    ASTRA_AI_HOME=/app/data \
    KNOWLEDGE_DIR=/app/data/knowledge \
    DOCUMENTS_DIR=/app/data/documents \
    DATABASE_DIR=/app/data/database \
    LOG_DIR=/app/data/logs \
    CACHE_DIR=/app/data/cache \
    BACKUP_DIR=/app/data/backups \
    ASTRA_QDRANT_URL=http://qdrant:6333 \
    ASTRA_OLLAMA_URL=http://host.docker.internal:11434
WORKDIR /app
COPY --from=builder /usr/local /usr/local
COPY --from=builder /build/app ./app
COPY --from=builder /build/migrations ./migrations
RUN mkdir -p /app/data/knowledge /app/data/documents /app/data/database \
    /app/data/logs /app/data/cache /app/data/backups \
    && groupadd --gid "${ASTRA_GID}" astra \
    && useradd --uid "${ASTRA_UID}" --gid "${ASTRA_GID}" --no-create-home \
        --shell /usr/sbin/nologin astra \
    && chown -R "${ASTRA_UID}:${ASTRA_GID}" /app
USER ${ASTRA_UID}:${ASTRA_GID}
EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
