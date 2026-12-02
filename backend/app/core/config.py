from __future__ import annotations

import os
from pathlib import Path
from typing import Annotated, Self
from urllib.parse import urlsplit

from pydantic import AliasChoices, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="",
        extra="ignore",
        case_sensitive=True,
        populate_by_name=True,
    )

    ai_home: Path | None = Field(default=None, validation_alias="ASTRA_AI_HOME")
    ollama_host: str | None = Field(default=None, validation_alias="OLLAMA_HOST")
    ollama_models: Path | None = Field(default=None, validation_alias="OLLAMA_MODELS")
    ollama_model: str | None = Field(default=None, validation_alias="OLLAMA_MODEL")
    ollama_embedding_model: str = Field(
        default="nomic-embed-text",
        min_length=1,
        max_length=128,
        validation_alias=AliasChoices("ASTRA_EMBEDDING_MODEL", "OLLAMA_EMBEDDING_MODEL"),
    )
    knowledge_dir: Path | None = Field(default=None, validation_alias="KNOWLEDGE_DIR")
    documents_dir: Path | None = Field(default=None, validation_alias="DOCUMENTS_DIR")
    qdrant_storage: Path | None = Field(default=None, validation_alias="QDRANT_STORAGE")
    database_dir: Path | None = Field(default=None, validation_alias="DATABASE_DIR")
    log_dir: Path | None = Field(default=None, validation_alias="LOG_DIR")
    cache_dir: Path | None = Field(default=None, validation_alias="CACHE_DIR")
    backup_dir: Path | None = Field(default=None, validation_alias="BACKUP_DIR")
    qdrant_url: str = Field(
        default="http://127.0.0.1:6333",
        validation_alias=AliasChoices("ASTRA_QDRANT_URL"),
    )
    ollama_url: str | None = Field(
        default=None,
        validation_alias=AliasChoices("ASTRA_OLLAMA_URL"),
    )
    cors_allowed_origins: Annotated[list[str], NoDecode] = Field(
        default=["http://localhost:5173"],
        validation_alias="ASTRA_CORS_ALLOWED_ORIGINS",
    )
    request_timeout_seconds: float = Field(default=2.0, gt=0, le=10)
    fetch_connect_timeout_seconds: float = Field(
        default=3.0, gt=0, le=30, validation_alias="ASTRA_FETCH_CONNECT_TIMEOUT_SECONDS"
    )
    fetch_total_timeout_seconds: float = Field(
        default=20.0, gt=0, le=120, validation_alias="ASTRA_FETCH_TOTAL_TIMEOUT_SECONDS"
    )
    max_response_bytes: int = Field(
        default=5_000_000, gt=0, le=50_000_000, validation_alias="ASTRA_MAX_RESPONSE_BYTES"
    )
    max_redirects: int = Field(default=5, ge=0, le=10, validation_alias="ASTRA_MAX_REDIRECTS")
    allowed_ports: Annotated[list[int], NoDecode] = Field(
        default=[80, 443], validation_alias="ASTRA_ALLOWED_PORTS"
    )
    ingestion_user_agent: str = Field(
        default="AstraKnowledgeEngine/0.1.0 (+local knowledge ingestion)",
        min_length=1,
        max_length=256,
        validation_alias="ASTRA_INGESTION_USER_AGENT",
    )
    ingestion_concurrency: int = Field(
        default=2, ge=1, le=16, validation_alias="ASTRA_INGESTION_CONCURRENCY"
    )
    chunk_size: int = Field(default=1200, gt=0, le=20_000, validation_alias="ASTRA_CHUNK_SIZE")
    chunk_overlap: int = Field(default=150, ge=0, le=10_000, validation_alias="ASTRA_CHUNK_OVERLAP")
    max_content_chars: int = Field(
        default=2_000_000, gt=0, le=20_000_000, validation_alias="ASTRA_MAX_CONTENT_CHARS"
    )
    max_url_length: int = Field(
        default=2048, gt=0, le=8192, validation_alias="ASTRA_MAX_URL_LENGTH"
    )
    indexing_concurrency: int = Field(
        default=1, ge=1, le=8, validation_alias="ASTRA_INDEXING_CONCURRENCY"
    )
    embedding_batch_size: int = Field(
        default=4, ge=1, le=32, validation_alias="ASTRA_EMBEDDING_BATCH_SIZE"
    )
    embedding_timeout_seconds: float = Field(
        default=180, gt=0, le=600, validation_alias="ASTRA_EMBEDDING_TIMEOUT_SECONDS"
    )
    qdrant_timeout_seconds: float = Field(
        default=10, gt=0, le=120, validation_alias="ASTRA_QDRANT_TIMEOUT_SECONDS"
    )
    indexing_max_documents: int = Field(
        default=25, ge=1, le=500, validation_alias="ASTRA_INDEXING_MAX_DOCUMENTS"
    )
    indexing_max_attempts: int = Field(
        default=3, ge=1, le=10, validation_alias="ASTRA_INDEXING_MAX_ATTEMPTS"
    )
    indexing_status_cache_seconds: float = Field(
        default=5, gt=0, le=60, validation_alias="ASTRA_INDEXING_STATUS_CACHE_SECONDS"
    )
    indexing_cleanup_interval_seconds: float = Field(
        default=5, gt=0, le=300, validation_alias="ASTRA_INDEXING_CLEANUP_INTERVAL_SECONDS"
    )

    @field_validator("allowed_ports", mode="before")
    @classmethod
    def parse_allowed_ports(cls, value: str | list[int]) -> list[int]:
        ports = value.split(",") if isinstance(value, str) else value
        parsed: list[int] = []
        for port in ports:
            try:
                number = int(port)
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    "ASTRA_ALLOWED_PORTS must be a comma-separated list of ports"
                ) from exc
            if not 1 <= number <= 65535:
                raise ValueError("ASTRA_ALLOWED_PORTS entries must be between 1 and 65535")
            if number not in parsed:
                parsed.append(number)
        if not parsed:
            raise ValueError("ASTRA_ALLOWED_PORTS must contain at least one port")
        return parsed

    @field_validator("cors_allowed_origins", mode="before")
    @classmethod
    def parse_origins(cls, value: str | list[str]) -> list[str]:
        origins = value.split(",") if isinstance(value, str) else value
        parsed = [origin.strip().rstrip("/") for origin in origins if origin.strip()]
        if not parsed or "*" in parsed:
            raise ValueError("ASTRA_CORS_ALLOWED_ORIGINS must contain explicit origins")
        for origin in parsed:
            parts = urlsplit(origin)
            if (
                parts.scheme not in {"http", "https"}
                or not parts.netloc
                or parts.hostname == "*"
                or parts.username
                or parts.password
                or parts.path
                or parts.query
                or parts.fragment
            ):
                raise ValueError("ASTRA_CORS_ALLOWED_ORIGINS contains an invalid origin")
            try:
                port = parts.port
            except ValueError as exc:
                raise ValueError("ASTRA_CORS_ALLOWED_ORIGINS contains an invalid origin") from exc
            if port == 0:
                raise ValueError("ASTRA_CORS_ALLOWED_ORIGINS contains an invalid origin")
        return parsed

    @field_validator("qdrant_url", "ollama_url", "ollama_host")
    @classmethod
    def validate_service_url(cls, value: str | None) -> str | None:
        if value is None or value == "":
            return value
        parts = urlsplit(value)
        if (
            parts.scheme not in {"http", "https"}
            or not parts.netloc
            or parts.hostname == "*"
            or parts.username
            or parts.password
            or parts.query
            or parts.fragment
        ):
            raise ValueError("Service URL must be an HTTP(S) URL without credentials")
        try:
            port = parts.port
        except ValueError as exc:
            raise ValueError("Service URL must be an HTTP(S) URL without credentials") from exc
        if port == 0:
            raise ValueError("Service URL must be an HTTP(S) URL without credentials")
        return value.rstrip("/")

    @model_validator(mode="after")
    def normalize_ollama_url(self) -> Self:
        if self.ollama_url is None:
            self.ollama_url = self.ollama_host
        if self.chunk_overlap >= self.chunk_size:
            raise ValueError("ASTRA_CHUNK_OVERLAP must be smaller than ASTRA_CHUNK_SIZE")
        return self

    def validate_storage(self) -> None:
        directories: tuple[tuple[str, Path | None, bool], ...] = (
            ("ASTRA_AI_HOME", self.ai_home, False),
            ("KNOWLEDGE_DIR", self.knowledge_dir, True),
            ("DOCUMENTS_DIR", self.documents_dir, True),
            ("QDRANT_STORAGE", self.qdrant_storage, True),
            ("DATABASE_DIR", self.database_dir, True),
            ("LOG_DIR", self.log_dir, True),
            ("CACHE_DIR", self.cache_dir, True),
            ("BACKUP_DIR", self.backup_dir, True),
            ("OLLAMA_MODELS", self.ollama_models, False),
        )
        for variable, path, writable in directories:
            if path is None:
                if variable in {"QDRANT_STORAGE", "OLLAMA_MODELS"}:
                    continue
                raise ValueError(f"{variable} must be set")
            if not path.is_absolute():
                raise ValueError(f"{variable} must be an absolute path")
            if not path.exists() or not path.is_dir():
                raise ValueError(f"{variable} must point to an existing directory")
            if not os.access(path, os.R_OK):
                raise ValueError(f"{variable} must point to a readable directory")
            if writable and not os.access(path, os.W_OK):
                raise ValueError(f"{variable} must point to a writable directory")

    @property
    def effective_ollama_url(self) -> str:
        return self.ollama_url or "http://127.0.0.1:11434"

    @property
    def database_url(self) -> str:
        if self.database_dir is None:
            raise ValueError("DATABASE_DIR must be set")
        return f"sqlite:///{self.database_dir / 'astra.db'}"


def get_settings() -> Settings:
    env_file = os.environ.get("ASTRA_ENV_FILE")
    return Settings(_env_file=env_file if env_file else None)
