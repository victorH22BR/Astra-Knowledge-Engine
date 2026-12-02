from __future__ import annotations

from fastapi import APIRouter, Request, status

from app.core.errors import APIError
from app.schemas.indexing import (
    IndexingRunAccepted,
    ReconcileReport,
    ReconcileRequest,
    RetryRequest,
)
from app.services.indexing import IndexingManager, IndexingServiceError

router = APIRouter(prefix="/api/indexing", tags=["indexing"])


def _manager(request: Request) -> IndexingManager:
    return request.app.state.indexing_manager


@router.post(
    "/documents/{document_id}",
    response_model=IndexingRunAccepted,
    status_code=status.HTTP_202_ACCEPTED,
)
async def index_document(request: Request, document_id: str) -> IndexingRunAccepted:
    try:
        run_id, count = await _manager(request).create_document_run(document_id)
    except IndexingServiceError as exc:
        raise APIError(exc.status_code, exc.code, exc.message) from None
    return IndexingRunAccepted(run_id=run_id, selected_documents=count)


@router.post(
    "/batch",
    response_model=IndexingRunAccepted,
    status_code=status.HTTP_202_ACCEPTED,
)
async def index_batch(request: Request) -> IndexingRunAccepted:
    run_id, count = await _manager(request).create_batch_run()
    return IndexingRunAccepted(run_id=run_id, selected_documents=count)


@router.get("/runs/{run_id}")
async def get_run(request: Request, run_id: str) -> dict[str, object]:
    run = await _manager(request).get_run(run_id)
    if run is None:
        raise APIError(404, "not_found", "Indexing run not found.")
    return run


@router.get("/status")
async def get_status(request: Request) -> dict[str, object]:
    return await _manager(request).status()


@router.post(
    "/retry",
    response_model=IndexingRunAccepted,
    status_code=status.HTTP_202_ACCEPTED,
)
async def retry_failed(
    request: Request,
    payload: RetryRequest | None = None,
) -> IndexingRunAccepted:
    run_id, count = await _manager(request).create_retry_run(
        reset_attempts=payload.reset_attempts if payload else False
    )
    return IndexingRunAccepted(run_id=run_id, selected_documents=count)


@router.post("/reconcile", response_model=ReconcileReport)
async def reconcile(
    request: Request,
    payload: ReconcileRequest | None = None,
) -> ReconcileReport:
    try:
        report = await _manager(request).reconcile(dry_run=payload.dry_run if payload else True)
    except IndexingServiceError as exc:
        raise APIError(exc.status_code, exc.code, exc.message) from None
    return ReconcileReport.model_validate(report)
