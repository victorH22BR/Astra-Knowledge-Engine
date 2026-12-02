from __future__ import annotations

import asyncio
import hashlib
import logging
from collections.abc import Callable
from urllib.parse import urlsplit

from sqlalchemy import Engine

from app.core.config import Settings
from app.db.models import utc_now
from app.services.chunker import Chunker
from app.services.extractor import ContentExtractor
from app.services.fetcher import FetchError, URLFetcher
from app.services.ingestion_persistence import (
    RunSnapshot,
    create_pending_run,
    get_run,
    mark_run_failed,
    mark_run_running,
    persist_ingestion_result,
    recover_interrupted_runs,
)
from app.services.normalizer import normalize_content
from app.services.url_security import (
    normalize_url,
    validate_canonical_url,
)

logger = logging.getLogger("astra.ingestion")


class IngestionManager:
    def __init__(
        self,
        engine: Engine,
        settings: Settings,
        *,
        fetcher: URLFetcher | None = None,
        extractor: ContentExtractor | None = None,
        clock: Callable = utc_now,
    ) -> None:
        self.engine = engine
        self.settings = settings
        self.fetcher = fetcher or URLFetcher(settings, clock=clock)
        self.extractor = extractor or ContentExtractor()
        self.chunker = Chunker(settings.chunk_size, settings.chunk_overlap)
        self.clock = clock
        self.semaphore = asyncio.Semaphore(settings.ingestion_concurrency)
        self.tasks: set[asyncio.Task] = set()
        self.closing = False

    async def submit(
        self,
        url: str | None,
        *,
        source_id: str | None = None,
        category: str = "other",
    ) -> RunSnapshot:
        if self.closing:
            raise RuntimeError("The ingestion manager is shutting down")
        requested_url = url or ""
        run = await asyncio.to_thread(
            create_pending_run,
            self.engine,
            self.settings,
            requested_url,
            source_id=source_id,
        )
        task = asyncio.create_task(
            self._run(run.id, category),
            name=f"ingestion-{run.id}",
        )
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return run

    async def recover_interrupted(self) -> int:
        return await asyncio.to_thread(recover_interrupted_runs, self.engine)

    async def shutdown(self) -> None:
        self.closing = True
        tasks = list(self.tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _run(self, run_id: str, one_time_category: str) -> None:
        try:
            async with self.semaphore:
                await asyncio.to_thread(mark_run_running, self.engine, run_id)
                run = await asyncio.to_thread(get_run, self.engine, run_id)
                if run is None or run.status != "running":
                    return

                page = await self.fetcher.fetch(run.requested_url)
                extracted = await asyncio.to_thread(self.extractor.extract, page)
                normalized = await asyncio.to_thread(
                    normalize_content, extracted.text, self.settings.max_content_chars
                )
                if not normalized.text.strip():
                    raise FetchError("extraction_empty", "The page did not contain readable text")

                canonical = validate_canonical_url(
                    extracted.canonical_url, page.final_url, self.settings
                )
                canonical = normalize_url(canonical, self.settings) if canonical else None
                chunks = await asyncio.to_thread(self.chunker.chunk, normalized.text)
                if not chunks:
                    raise FetchError("extraction_empty", "The page did not contain readable text")
                content_hash = hashlib.sha256(normalized.text.encode("utf-8")).hexdigest()

                await asyncio.to_thread(
                    persist_ingestion_result,
                    self.engine,
                    run_id,
                    self.settings,
                    page,
                    extracted,
                    normalized.text,
                    normalized.content_truncated,
                    chunks,
                    content_hash,
                    canonical,
                    one_time_category,
                )
        except asyncio.CancelledError:
            await asyncio.shield(
                asyncio.to_thread(
                    mark_run_failed,
                    self.engine,
                    run_id,
                    "interrupted",
                    "The ingestion was interrupted before completion",
                    finished_at=self.clock(),
                )
            )
            raise
        except FetchError as exc:
            run = await asyncio.to_thread(get_run, self.engine, run_id)
            host = urlsplit(run.requested_url).hostname if run else "unknown"
            logger.warning(
                "ingestion failed",
                extra={
                    "request_id": run_id,
                    "host": host or "unknown",
                    "error_code": exc.code,
                },
            )
            await self._mark_failed(run_id, exc.code, exc.message)
        except Exception:
            run = await asyncio.to_thread(get_run, self.engine, run_id)
            host = urlsplit(run.requested_url).hostname if run else "unknown"
            logger.error(
                "ingestion failed with an internal error",
                extra={
                    "request_id": run_id,
                    "host": host or "unknown",
                    "error_code": "internal_error",
                },
            )
            await self._mark_failed(
                run_id, "internal_error", "The ingestion could not be completed"
            )

    async def _mark_failed(self, run_id: str, code: str, message: str) -> None:
        try:
            await asyncio.to_thread(
                mark_run_failed,
                self.engine,
                run_id,
                code,
                message,
                finished_at=self.clock(),
            )
        except Exception:
            logger.error(
                "failed to persist ingestion failure status",
                extra={
                    "request_id": run_id,
                    "error_code": "internal_error",
                },
            )
