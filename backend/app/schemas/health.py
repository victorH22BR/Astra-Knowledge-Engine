from datetime import datetime
from typing import Literal

from pydantic import BaseModel


class ServiceHealth(BaseModel):
    status: Literal["up", "down"]
    detail: str | None = None


class HealthResponse(BaseModel):
    status: Literal["ok", "degraded"]
    version: str
    timestamp: datetime
    services: dict[str, ServiceHealth]
