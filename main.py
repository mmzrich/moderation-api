"""HTTP application for advertisement moderation."""

import asyncio
import logging
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.exceptions import RedisError

import metrics
from database import checkout, database_url
from routers.predict import router as prediction_router
from services.cache import create_client
from services.model import ModelError, create_slots
from tracing import configure_logging, trace

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app):
    configure_logging("api")
    app.state.model_slots = create_slots()
    async with (
        asyncpg.create_pool(
            database_url(), min_size=0, max_size=10, command_timeout=2
        ) as pool,
        create_client() as redis,
    ):
        app.state.pool = pool
        app.state.redis = redis
        yield


app = FastAPI(lifespan=lifespan, title="Advertisement Moderation API", version="1.0.0")
app.include_router(prediction_router)


@app.middleware("http")
async def request_context(request, call_next):
    with trace(request.headers.get("X-Request-ID")) as request_id:
        request.state.trace_id = request_id
        response = await metrics.measure(request, call_next)
        response.headers["X-Request-ID"] = request_id
        logger.info("%s %s %s", request.method, request.url.path, response.status_code)
        return response


@app.get("/metrics", include_in_schema=False)
async def export_metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/health/live")
async def live():
    return {"status": "ok"}


@app.get("/health/ready")
async def ready(request: Request):
    try:
        async with asyncio.timeout(0.5), checkout(request.app.state.pool) as db:
            await db.fetchval("SELECT 1")
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError):
        return JSONResponse(
            status_code=503, content={"status": "unavailable", "dependency": "postgres"}
        )
    try:
        await request.app.state.redis.ping()
    except (RedisError, OSError):
        return {"status": "degraded", "dependency": "redis"}
    return {"status": "ok"}


@app.exception_handler(ModelError)
async def model_error(request, exc):
    return JSONResponse(
        status_code=503, content={"detail": "Model unavailable. Try /async_predict"}
    )


@app.exception_handler(TimeoutError)
@app.exception_handler(ConnectionError)
@app.exception_handler(asyncpg.PostgresConnectionError)
@app.exception_handler(asyncpg.CannotConnectNowError)
@app.exception_handler(asyncpg.TooManyConnectionsError)
async def unavailable(request, exc):
    return JSONResponse(status_code=503, content={"detail": "PostgreSQL unavailable"})


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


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
    with trace(request.state.trace_id) as request_id:
        logger.exception("Unexpected error while processing %s", request.url.path)
        return JSONResponse(
            status_code=500,
            content={"detail": "Internal server error"},
            headers={"X-Request-ID": request_id},
        )


def custom_openapi() -> dict:
    """Keep the documented validation status consistent with the handler."""
    if app.openapi_schema is None:
        schema = get_openapi(title=app.title, version=app.version, routes=app.routes)
        for methods in schema["paths"].values():
            for operation in methods.values():
                operation["responses"].pop("422", None)
        app.openapi_schema = schema
    return app.openapi_schema


app.openapi = custom_openapi
