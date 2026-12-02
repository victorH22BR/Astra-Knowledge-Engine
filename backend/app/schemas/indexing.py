from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class IndexingRunAccepted(BaseModel):
    run_id: str
    selected_documents: int


class RetryRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reset_attempts: bool = False


class ReconcileRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dry_run: bool = True


class ReconcileReport(BaseModel):
    run_id: str
    dry_run: bool
    collections_checked: int
    points_checked: int
    orphaned_points: int
    stale_version_points: int
    missing_vectors: int
    registry_inconsistencies: list[str] = Field(default_factory=list)
    repaired_points: int
    requeued_documents: int
