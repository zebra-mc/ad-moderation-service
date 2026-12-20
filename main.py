import asyncio
import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from database import DEFAULT_DATABASE_URL, Database, DatabaseUnavailableError
from observability.metrics import MODEL_CONCURRENCY_LIMIT, MetricsMiddleware
from observability.tracing import TraceMiddleware, trace_context
from repositories.moderation import ModerationRepository
from routers.moderation import router as moderation_router
from services.moderation import ModelError, ModelRejectedError, ModelTimeoutError, ModerationService
from settings import REDIS_URL
from storages.predictions import PredictionCache

logger = logging.getLogger(__name__)


async def validation_exception_handler(request: Request, exc: RequestValidationError):
    errors = [
        {key: error[key] for key in ("type", "loc", "msg")}
        for error in exc.errors()
    ]
    return JSONResponse(
        status_code=status.HTTP_400_BAD_REQUEST,
        content={"detail": jsonable_encoder(errors)},
    )


async def unhandled_exception_handler(request: Request, exc: Exception):
    value = getattr(request.state, "trace_id", None)
    with trace_context(value):
        logger.exception("Unhandled error while processing %s", request.url.path)
    return JSONResponse(
        headers={"X-Request-ID": value} if value else None,
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={"detail": "Internal Server Error"},
    )


def create_app(
    database_url: str | None = None, *, cache: PredictionCache | None = None,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        dsn = database_url if database_url is not None else os.getenv(
            "DATABASE_URL", DEFAULT_DATABASE_URL,
        )
        database = Database(dsn)
        prediction_cache = cache if cache is not None else PredictionCache(
            os.getenv("REDIS_URL", REDIS_URL), database_url=dsn,
        )
        app.state.database = database
        app.state.prediction_cache = prediction_cache
        app.state.moderation_service = ModerationService(
            ModerationRepository(), database.get_connection, prediction_cache,
        )
        MODEL_CONCURRENCY_LIMIT.set(app.state.moderation_service.model_max_concurrency)
        try:
            yield
        finally:
            try:
                if cache is None:
                    await prediction_cache.close()
            finally:
                await database.close()

    app = FastAPI(title="Ad moderation service", lifespan=lifespan)
    app.add_middleware(MetricsMiddleware)
    app.add_middleware(TraceMiddleware)
    app.include_router(moderation_router)
    app.add_exception_handler(RequestValidationError, validation_exception_handler)
    app.add_exception_handler(Exception, unhandled_exception_handler)

    @app.exception_handler(ModelRejectedError)
    async def model_rejected(request: Request, exc: ModelRejectedError):
        return JSONResponse(status_code=503, content={"detail": str(exc)}, headers={"Retry-After": "1"})

    @app.exception_handler(ModelTimeoutError)
    async def model_timeout(request: Request, exc: ModelTimeoutError):
        return JSONResponse(status_code=503, content={"detail": "Model timeout. Try /async_predict."})

    @app.exception_handler(ModelError)
    async def model_error(request: Request, exc: ModelError):
        return JSONResponse(status_code=503, content={"detail": "Model unavailable"})

    @app.exception_handler(DatabaseUnavailableError)
    async def database_unavailable(request: Request, exc: DatabaseUnavailableError):
        return JSONResponse(status_code=503, content={"detail": "Database unavailable"})

    @app.get("/metrics", include_in_schema=False)
    async def metrics():
        return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})

    @app.get("/health/live")
    async def live():
        return {"status": "ok"}

    @app.get("/health/ready")
    async def ready(request: Request):
        unavailable = []
        try:
            async with asyncio.timeout(1):
                async with request.app.state.database.get_connection() as conn:
                    await conn.fetchval("SELECT 1", timeout=0.5)
        except Exception:
            unavailable.append("postgresql")
        try:
            async with asyncio.timeout(0.4):
                if not await request.app.state.prediction_cache.ping():
                    unavailable.append("redis")
        except Exception:
            unavailable.append("redis")
        if "postgresql" in unavailable:
            return JSONResponse(status_code=503, content={"status": "unavailable", "unavailable": unavailable})
        return {"status": "degraded" if unavailable else "ok", "unavailable": unavailable}

    @app.get("/")
    async def root():
        return {"message": "Hello World"}

    # FastAPI documents 422 by default, but validation errors return 400.
    default_openapi = app.openapi

    def custom_openapi():
        schema = default_openapi()
        for path, method in (
            ("/predict", "post"),
            ("/simple_predict", "get"),
            ("/async_predict", "post"),
            ("/moderation_result/{task_id}", "get"),
            ("/close", "post"),
        ):
            schema["paths"][path][method]["responses"].pop("422", None)
        return schema

    app.openapi = custom_openapi
    return app


app = create_app()
