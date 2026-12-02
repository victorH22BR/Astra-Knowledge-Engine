from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.main import create_app


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    paths = {}
    for name in (
        "ai_home",
        "knowledge_dir",
        "documents_dir",
        "qdrant_storage",
        "database_dir",
        "log_dir",
        "cache_dir",
        "backup_dir",
        "ollama_models",
    ):
        directory = tmp_path / name
        directory.mkdir()
        paths[name] = directory
    return Settings(**paths, qdrant_url="http://qdrant.invalid", ollama_url="http://ollama.invalid")


@pytest.fixture
def client(settings: Settings):
    with TestClient(create_app(settings)) as test_client:
        yield test_client
