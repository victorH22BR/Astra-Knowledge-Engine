from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from app.core.config import Settings
from app.main import create_app


def test_storage_validation_accepts_temporary_directories(settings: Settings) -> None:
    settings.validate_storage()


def test_startup_runs_storage_validation(settings: Settings) -> None:
    settings.knowledge_dir = None
    with pytest.raises(ValueError, match="KNOWLEDGE_DIR must be set"):
        with TestClient(create_app(settings)):
            pass


def test_storage_validation_rejects_missing_directory(settings: Settings) -> None:
    settings.knowledge_dir = None
    with pytest.raises(ValueError, match="KNOWLEDGE_DIR must be set"):
        settings.validate_storage()


def test_storage_validation_rejects_relative_directory(settings: Settings) -> None:
    settings.knowledge_dir = Path("relative")
    with pytest.raises(ValueError, match="KNOWLEDGE_DIR must be an absolute path"):
        settings.validate_storage()


def test_storage_validation_rejects_nonexistent_directory(
    settings: Settings, tmp_path: Path
) -> None:
    settings.documents_dir = tmp_path / "does-not-exist"
    with pytest.raises(ValueError, match="DOCUMENTS_DIR must point to an existing directory"):
        settings.validate_storage()


def test_storage_validation_rejects_nonwritable_directory(settings: Settings, monkeypatch) -> None:
    from app.core import config

    original_access = config.os.access

    def deny_database_write(path, mode):
        if path == settings.database_dir and mode & config.os.W_OK:
            return False
        return original_access(path, mode)

    monkeypatch.setattr(config.os, "access", deny_database_write)
    with pytest.raises(ValueError, match="DATABASE_DIR must point to a writable directory"):
        settings.validate_storage()


def test_cors_rejects_wildcard() -> None:
    with pytest.raises(ValidationError):
        Settings(ASTRA_CORS_ALLOWED_ORIGINS="*")


def test_service_url_rejects_credentials() -> None:
    with pytest.raises(ValidationError):
        Settings(ASTRA_QDRANT_URL="http://user:password@localhost:6333")


def test_service_url_rejects_invalid_port() -> None:
    with pytest.raises(ValidationError):
        Settings(ASTRA_QDRANT_URL="http://localhost:not-a-port")


def test_invalid_origin_rejected() -> None:
    with pytest.raises(ValidationError):
        Settings(ASTRA_CORS_ALLOWED_ORIGINS="http://localhost:5173/path")
