import logging
from contextlib import asynccontextmanager
from uuid import UUID, uuid4

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware

from app import __version__
from app.api.health import router
from app.api.indexing import router as indexing_router
from app.api.knowledge import router as knowledge_router
from app.core.config import Settings, get_settings
from app.core.errors import register_exception_handlers
from app.core.logging import configure_logging
from app.db.database import create_database_engine, initialize_database
from app.services.indexing import IndexingManager
from app.services.ingestion import IngestionManager
from app.services.migration_snapshot import MigrationSnapshotWorker


def create_app(settings: Settings | None = None) -> FastAPI:
    app_settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app_settings.validate_storage()
        if app_settings.log_dir is None:
            raise ValueError("LOG_DIR must be set")
        configure_logging(app_settings.log_dir)
        engine = create_database_engine(app_settings.database_url)
        initialize_database(engine)
        app.state.engine = engine
        app.state.settings = app_settings
        ingestion_manager = IngestionManager(engine, app_settings)
        app.state.ingestion_manager = ingestion_manager
        await ingestion_manager.recover_interrupted()
        indexing_manager = IndexingManager(engine, app_settings)
        app.state.indexing_manager = indexing_manager
        app.state.migration_snapshot_worker = MigrationSnapshotWorker(
            engine,
            app_settings,
            embedding_client=indexing_manager.embedding,
            qdrant_service=indexing_manager.qdrant,
            inference_semaphore=indexing_manager.inference_semaphore,
        )
        await indexing_manager.recover_interrupted()
        await indexing_manager.start_cleanup_worker()
        logging.getLogger(__name__).info("Application startup complete")
        try:
            yield
        finally:
            await indexing_manager.shutdown()
            await ingestion_manager.shutdown()
            engine.dispose()

    application = FastAPI(title="Astra Knowledge Engine", version=__version__, lifespan=lifespan)
    application.state.settings = app_settings
    application.add_middleware(
        CORSMiddleware,
        allow_origins=app_settings.cors_allowed_origins,
        allow_credentials=False,
        allow_methods=["GET", "POST", "PATCH", "DELETE"],
        allow_headers=["Accept", "Content-Type", "X-Request-ID"],
    )

    @application.middleware("http")
    async def request_context(request: Request, call_next):
        try:
            request_id = str(UUID(request.headers.get("X-Request-ID", "")))
        except ValueError:
            request_id = str(uuid4())
        request.state.request_id = request_id
        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        logging.getLogger("astra.request").info(
            "request completed",
            extra={
                "request_id": request_id,
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
            },
        )
        return response

    application.include_router(router)
    application.include_router(knowledge_router)
    application.include_router(indexing_router)
    register_exception_handlers(application)
    return application


app = create_app()
