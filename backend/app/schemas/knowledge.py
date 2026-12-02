from __future__ import annotations

from datetime import datetime
from typing import Generic, TypeVar

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.db.models import DocumentStatus, IngestionStatus, SourceCategory, SourceType

T = TypeVar("T")


class Page(BaseModel, Generic[T]):
    items: list[T]
    total: int
    limit: int
    offset: int


class SourceCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    name: str = Field(min_length=1, max_length=160)
    url: str = Field(min_length=1, max_length=8192)
    description: str | None = Field(default=None, max_length=2000)
    category: SourceCategory = SourceCategory.OTHER


class SourceUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    name: str | None = Field(default=None, min_length=1, max_length=160)
    description: str | None = Field(default=None, max_length=2000)
    category: SourceCategory | None = None
    enabled: bool | None = None

    @model_validator(mode="after")
    def require_update_fields(self) -> SourceUpdate:
        if not self.model_fields_set:
            raise ValueError("At least one field must be provided")
        if any(
            getattr(self, field) is None
            for field in self.model_fields_set
            if field != "description"
        ):
            raise ValueError("Update fields cannot be null")
        return self


class OneTimeIngestionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    url: str = Field(min_length=1, max_length=8192)
    category: SourceCategory = SourceCategory.OTHER


class IngestionRunRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    source_id: str | None
    document_id: str | None
    requested_url: str
    status: IngestionStatus
    error_code: str | None
    error_message: str | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    chunks_created: int
    content_hash: str | None
    previous_content_hash: str | None
    duplicate: bool


class SourceRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    name: str
    url: str
    host: str
    description: str | None
    category: SourceCategory
    source_type: SourceType
    enabled: bool
    created_at: datetime
    updated_at: datetime
    last_ingested_at: datetime | None
    last_run_status: IngestionStatus | None
    last_run_error_code: str | None


class SourceDetail(SourceRead):
    last_run: IngestionRunRead | None


class DocumentSummary(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    source_id: str | None
    source_name: str | None
    original_url: str
    title: str
    description: str | None
    category: SourceCategory
    retrieved_at: datetime
    status: DocumentStatus
    version: int
    chunk_count: int
    char_count: int
    content_truncated: bool


class DocumentDetail(DocumentSummary):
    normalized_url: str
    final_url: str
    canonical_url: str | None
    published_at: datetime | None
    content_hash: str
    content: str
    created_at: datetime
    updated_at: datetime


class ChunkRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    document_id: str
    chunk_index: int
    text: str
    char_count: int
    token_estimate: int
    heading_path: str
    start_offset: int
    end_offset: int
    content_hash: str
