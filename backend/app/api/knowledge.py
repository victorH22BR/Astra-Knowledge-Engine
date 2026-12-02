from __future__ import annotations

import asyncio
from typing import Annotated

from fastapi import APIRouter, Query, Request, Response, status

from app.core.errors import APIError
from app.db.models import DocumentStatus, IngestionStatus, SourceCategory
from app.schemas.knowledge import (
    ChunkRead,
    DocumentDetail,
    DocumentSummary,
    IngestionRunRead,
    OneTimeIngestionRequest,
    Page,
    SourceCreate,
    SourceDetail,
    SourceRead,
    SourceUpdate,
)
from app.services import knowledge
from app.services.ingestion import IngestionManager
from app.services.ingestion_persistence import (
    ActiveRunExists,
    RunSnapshot,
    SourceDisabled,
    SourceMissing,
)
from app.services.url_security import URLSecurityError

router = APIRouter(prefix="/api")


async def _submit_ingestion(
    request: Request,
    url: str | None,
    *,
    source_id: str | None = None,
    category: str = "other",
) -> RunSnapshot:
    manager: IngestionManager = request.app.state.ingestion_manager
    try:
        return await manager.submit(url, source_id=source_id, category=category)
    except URLSecurityError as exc:
        raise APIError(422, exc.code, str(exc)) from None
    except SourceDisabled:
        raise APIError(409, "source_disabled", "This source is disabled.") from None
    except SourceMissing:
        raise APIError(404, "not_found", "Source not found.") from None
    except ActiveRunExists as exc:
        raise APIError(
            409,
            "already_running",
            "An ingestion for this URL is already pending or running.",
            {"existing_run_id": exc.run_id},
        ) from None


@router.post("/sources", response_model=SourceRead, status_code=status.HTTP_201_CREATED)
async def create_source(request: Request, payload: SourceCreate) -> SourceRead:
    return await asyncio.to_thread(
        knowledge.create_source,
        request.app.state.engine,
        request.app.state.settings,
        payload,
    )


@router.get("/sources", response_model=Page[SourceRead])
async def list_sources(
    request: Request,
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    category: SourceCategory | None = None,
    enabled: bool | None = None,
) -> Page[SourceRead]:
    return await asyncio.to_thread(
        knowledge.list_sources,
        request.app.state.engine,
        limit=limit,
        offset=offset,
        category=category,
        enabled=enabled,
    )


@router.get("/sources/{source_id}", response_model=SourceDetail)
async def get_source(request: Request, source_id: str) -> SourceDetail:
    return await asyncio.to_thread(knowledge.get_source, request.app.state.engine, source_id)


@router.patch("/sources/{source_id}", response_model=SourceRead)
async def update_source(request: Request, source_id: str, payload: SourceUpdate) -> SourceRead:
    return await asyncio.to_thread(
        knowledge.update_source, request.app.state.engine, source_id, payload
    )


@router.delete("/sources/{source_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_source(
    request: Request,
    source_id: str,
    delete_documents: bool = Query(default=False),
) -> Response:
    await asyncio.to_thread(
        knowledge.delete_source,
        request.app.state.engine,
        source_id,
        delete_documents=delete_documents,
    )
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post(
    "/sources/{source_id}/ingest",
    response_model=IngestionRunRead,
    status_code=status.HTTP_202_ACCEPTED,
)
async def ingest_source(request: Request, source_id: str) -> IngestionRunRead:
    run = await _submit_ingestion(request, None, source_id=source_id)
    return IngestionRunRead.model_validate(run)


@router.post(
    "/ingestions",
    response_model=IngestionRunRead,
    status_code=status.HTTP_202_ACCEPTED,
)
async def ingest_url(request: Request, payload: OneTimeIngestionRequest) -> IngestionRunRead:
    run = await _submit_ingestion(request, payload.url, category=payload.category.value)
    return IngestionRunRead.model_validate(run)


@router.get("/ingestions/{run_id}", response_model=IngestionRunRead)
async def get_ingestion(request: Request, run_id: str) -> IngestionRunRead:
    return await asyncio.to_thread(knowledge.get_run_read, request.app.state.engine, run_id)


@router.get("/ingestions", response_model=Page[IngestionRunRead])
async def list_ingestions(
    request: Request,
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    source_id: str | None = None,
    status_filter: Annotated[IngestionStatus | None, Query(alias="status")] = None,
) -> Page[IngestionRunRead]:
    return await asyncio.to_thread(
        knowledge.list_runs,
        request.app.state.engine,
        limit=limit,
        offset=offset,
        source_id=source_id,
        status=status_filter,
    )


@router.get("/documents", response_model=Page[DocumentSummary])
async def list_documents(
    request: Request,
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    source_id: str | None = None,
    category: SourceCategory | None = None,
    status_filter: Annotated[DocumentStatus | None, Query(alias="status")] = None,
    q: Annotated[str | None, Query(min_length=1, max_length=500)] = None,
) -> Page[DocumentSummary]:
    return await asyncio.to_thread(
        knowledge.list_documents,
        request.app.state.engine,
        limit=limit,
        offset=offset,
        source_id=source_id,
        category=category,
        status=status_filter,
        title=q,
    )


@router.get("/documents/{document_id}", response_model=DocumentDetail)
async def get_document(request: Request, document_id: str) -> DocumentDetail:
    return await asyncio.to_thread(knowledge.get_document, request.app.state.engine, document_id)


@router.get("/documents/{document_id}/chunks", response_model=Page[ChunkRead])
async def list_document_chunks(
    request: Request,
    document_id: str,
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
) -> Page[ChunkRead]:
    return await asyncio.to_thread(
        knowledge.list_document_chunks,
        request.app.state.engine,
        document_id,
        limit=limit,
        offset=offset,
    )


@router.delete("/documents/{document_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_document(request: Request, document_id: str) -> Response:
    await asyncio.to_thread(knowledge.delete_document, request.app.state.engine, document_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)
