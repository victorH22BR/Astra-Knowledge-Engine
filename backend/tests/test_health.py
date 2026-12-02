import httpx
from fastapi.testclient import TestClient
from sqlalchemy.exc import SQLAlchemyError

from app.api import health as health_api
from app.main import create_app
from app.schemas.health import ServiceHealth
from app.services import health as health_service


def test_health_all_services_up(client: TestClient, monkeypatch) -> None:
    async def up_database(_engine):
        return ServiceHealth(status="up")

    async def up_external(*_args):
        return ServiceHealth(status="up"), ServiceHealth(status="up")

    monkeypatch.setattr(health_api, "database_health", up_database)
    monkeypatch.setattr(health_api, "external_services_health", up_external)
    response = client.get("/api/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"
    assert set(response.json()["services"]) == {"database", "qdrant", "ollama"}
    assert response.json()["services"]["database"] == {"status": "up"}
    assert response.headers["x-request-id"]


def test_database_check_reports_up_and_down(settings, monkeypatch) -> None:
    import asyncio

    with TestClient(create_app(settings)) as test_client:
        engine = test_client.app.state.engine
        assert asyncio.run(health_service.database_health(engine)).status == "up"

        def fail_check(_engine):
            raise SQLAlchemyError("private database path and secret")

        monkeypatch.setattr(health_service, "check_database", fail_check)
        down = asyncio.run(health_service.database_health(engine))
        assert down.status == "down"
        assert down.detail == "database unavailable"


def test_database_failure_degrades_health_endpoint(client: TestClient, monkeypatch) -> None:
    async def down_database(_engine):
        return ServiceHealth(status="down", detail="database unavailable")

    async def up_external(*_args):
        return ServiceHealth(status="up"), ServiceHealth(status="up")

    monkeypatch.setattr(health_api, "database_health", down_database)
    monkeypatch.setattr(health_api, "external_services_health", up_external)
    response = client.get("/api/health")
    assert response.status_code == 200
    assert response.json()["status"] == "degraded"
    assert response.json()["services"]["database"]["status"] == "down"


def test_http_service_failure_is_safe(monkeypatch) -> None:
    async def fail_get(*_args, **_kwargs):
        raise httpx.ConnectError("secret host / internal path")

    monkeypatch.setattr(httpx.AsyncClient, "get", fail_get)
    import asyncio

    result = asyncio.run(health_service.http_service_health("http://private.invalid", 0.1))
    assert result.status == "down"
    assert result.detail == "connection refused"
    assert "private" not in str(result.model_dump())


def test_http_service_timeout_is_safe(monkeypatch) -> None:
    async def timeout_get(*_args, **_kwargs):
        raise httpx.ReadTimeout("raw timeout text")

    monkeypatch.setattr(httpx.AsyncClient, "get", timeout_get)
    import asyncio

    result = asyncio.run(health_service.http_service_health("http://qdrant.invalid", 0.1))
    assert result.status == "down"
    assert result.detail == "timeout"


async def test_external_health_uses_ollama_version_endpoint(monkeypatch) -> None:
    requested_urls = []

    async def successful_get(_client, url, **_kwargs):
        requested_urls.append(str(url))
        return httpx.Response(200, request=httpx.Request("GET", str(url)))

    monkeypatch.setattr(httpx.AsyncClient, "get", successful_get)
    qdrant, ollama = await health_service.external_services_health(
        "http://qdrant:6333",
        "http://host.docker.internal:11434",
        2.0,
    )
    assert qdrant.status == ollama.status == "up"
    assert "http://host.docker.internal:11434/api/version" in requested_urls


def test_dependency_failure_does_not_prevent_startup(client: TestClient, monkeypatch) -> None:
    async def down_external(*_args):
        return (
            ServiceHealth(status="down", detail="connection refused"),
            ServiceHealth(status="down", detail="timeout"),
        )

    monkeypatch.setattr(health_api, "external_services_health", down_external)
    response = client.get("/api/health")
    assert response.status_code == 200
    assert response.json()["status"] == "degraded"
    assert response.json()["services"]["qdrant"]["status"] == "down"
    assert "timeout" == response.json()["services"]["ollama"]["detail"]
    assert "/tmp/" not in response.text


def test_errors_use_safe_consistent_shape(client: TestClient) -> None:
    response = client.get("/api/not-a-route")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"
    assert response.json()["error"]["request_id"]
    assert "detail" not in response.json()


def test_untrusted_request_id_is_replaced(client: TestClient) -> None:
    response = client.get("/api/not-a-route", headers={"X-Request-ID": "secret\nvalue"})
    assert response.headers["x-request-id"] != "secret\nvalue"
    assert response.json()["error"]["request_id"] == response.headers["x-request-id"]
