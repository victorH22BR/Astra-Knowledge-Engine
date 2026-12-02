from datetime import UTC, datetime

from fastapi import APIRouter, Request

from app import __version__
from app.schemas.health import HealthResponse
from app.services.health import database_health, external_services_health

router = APIRouter(prefix="/api")


@router.get("/health", response_model=HealthResponse, response_model_exclude_none=True)
async def get_health(request: Request) -> HealthResponse:
    settings = request.app.state.settings
    database = await database_health(request.app.state.engine)
    qdrant, ollama = await external_services_health(
        settings.qdrant_url,
        settings.effective_ollama_url,
        settings.request_timeout_seconds,
    )
    services = {"database": database, "qdrant": qdrant, "ollama": ollama}
    overall = "ok" if all(service.status == "up" for service in services.values()) else "degraded"
    return HealthResponse(
        status=overall,
        version=__version__,
        timestamp=datetime.now(UTC),
        services=services,
    )
