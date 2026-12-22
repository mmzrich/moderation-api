"""HTTP application for advertisement moderation."""

import logging
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from clients.redis import RedisStorage
from database import create_pool
from observability.http import ObservabilityMiddleware
from observability.logging import configure_logging
from repositories.cache import PredictionCache
from routers.health import router as health_router
from routers.predict import router as prediction_router
from routers.tasks import router as tasks_router
from services.cached_predictions import CachedPredictionService
from services.model import Model, ModelUnavailable
from settings import settings

logger = logging.getLogger(__name__)

@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging("api")
    redis = RedisStorage(settings.redis_url, settings.redis_timeout)
    try:
        async with create_pool() as pool:
            app.state.pool = pool
            app.state.redis = redis
            app.state.model = Model()
            app.state.cached = CachedPredictionService(
                PredictionCache(redis, settings.cache_ttl), app.state.model
            )
            yield
    finally:
        await redis.aclose()


app = FastAPI(title="Advertisement Moderation API", version="2.0.0", lifespan=lifespan)
app.add_middleware(ObservabilityMiddleware)
app.include_router(prediction_router)
app.include_router(tasks_router)
app.include_router(health_router)


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


@app.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.exception_handler(RequestValidationError)
async def validation_error_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    errors = [
        {"loc": list(error["loc"]), "msg": error["msg"], "type": error["type"]}
        for error in exc.errors()
    ]
    return JSONResponse(status_code=400, content={"detail": errors})


@app.exception_handler(Exception)
async def internal_error_handler(request: Request, exc: Exception) -> JSONResponse:
    current = getattr(request.state, "trace_id", "-")
    logger.error("request_error", exc_info=exc, extra={"trace_id": current})
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error"},
        headers={"X-Trace-Id": current},
    )


@app.exception_handler(ModelUnavailable)
async def model_error_handler(request: Request, exc: ModelUnavailable) -> JSONResponse:
    headers = {"Retry-After": str(exc.retry_after)} if exc.retry_after else None
    return JSONResponse(status_code=503, content={"detail": "Model unavailable"}, headers=headers)


@app.exception_handler(asyncpg.PostgresConnectionError)
@app.exception_handler(TimeoutError)
@app.exception_handler(OSError)
async def storage_error_handler(request: Request, exc: Exception) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": "Storage unavailable"})


def custom_openapi() -> dict:
    """Keep the documented validation status consistent with the handler."""
    if app.openapi_schema is None:
        schema = get_openapi(title=app.title, version=app.version, routes=app.routes)
        for path in schema["paths"].values():
            for operation in path.values():
                responses = operation.get("responses", {})
                responses.pop("422", None)
        app.openapi_schema = schema
    return app.openapi_schema


app.openapi = custom_openapi
