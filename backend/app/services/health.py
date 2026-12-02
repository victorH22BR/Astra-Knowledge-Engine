import asyncio

import httpx
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from app.db.database import check_database
from app.schemas.health import ServiceHealth


async def database_health(engine: Engine) -> ServiceHealth:
    try:
        if await asyncio.to_thread(check_database, engine):
            return ServiceHealth(status="up")
    except SQLAlchemyError:
        pass
    return ServiceHealth(status="down", detail="database unavailable")


async def http_service_health(url: str, timeout_seconds: float) -> ServiceHealth:
    try:
        async with httpx.AsyncClient(timeout=timeout_seconds) as client:
            response = await client.get(url)
        if response.is_success:
            return ServiceHealth(status="up")
        return ServiceHealth(status="down", detail="service unavailable")
    except httpx.TimeoutException:
        return ServiceHealth(status="down", detail="timeout")
    except httpx.ConnectError:
        return ServiceHealth(status="down", detail="connection refused")
    except httpx.HTTPError:
        return ServiceHealth(status="down", detail="service unavailable")


async def external_services_health(
    qdrant_url: str, ollama_url: str, timeout_seconds: float
) -> tuple[ServiceHealth, ServiceHealth]:
    qdrant, ollama = await asyncio.gather(
        http_service_health(f"{qdrant_url}/readyz", timeout_seconds),
        http_service_health(f"{ollama_url}/api/version", timeout_seconds),
    )
    return qdrant, ollama
