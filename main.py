import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from database import DEFAULT_DATABASE_URL, Database
from repositories.moderation import ModerationRepository
from routers.moderation import router as moderation_router
from services.moderation import ModerationService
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
    logger.exception("Unhandled error while processing %s", request.url.path)
    return JSONResponse(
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
            os.getenv("REDIS_URL", REDIS_URL),
        )
        app.state.database = database
        app.state.prediction_cache = prediction_cache
        app.state.moderation_service = ModerationService(
            ModerationRepository(), database.get_connection, prediction_cache,
        )
        try:
            yield
        finally:
            try:
                if cache is None:
                    await prediction_cache.close()
            finally:
                await database.close()

    app = FastAPI(title="Ad moderation service", lifespan=lifespan)
    app.include_router(moderation_router)
    app.add_exception_handler(RequestValidationError, validation_exception_handler)
    app.add_exception_handler(Exception, unhandled_exception_handler)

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
