"""Prediction endpoint and its dependencies."""

import asyncio
import logging
from typing import Annotated

import asyncpg
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path, Request

import metrics
from database import checkout, get_connection
from repositories import tasks
from repositories.items import ItemsRepository
from repositories.predictions import InMemoryPredictionRepository
from schemas.prediction import (
    ErrorResponse,
    ModerationResult,
    PredictionRequest,
    SimplePredictionRequest,
    ValidationErrorResponse,
)
from services import cache, model
from services.audit import write_prediction
from services.moderation import ModerationService

router = APIRouter()
repository = InMemoryPredictionRepository()


def get_moderation_service() -> ModerationService:
    return ModerationService(repository)


class ItemReader:
    def __init__(self, pool):
        self.pool = pool

    async def get_for_prediction(self, item_id):
        async with checkout(self.pool) as db:
            return await ItemsRepository(db).get_for_prediction(item_id)


async def get_items_repository(request: Request):
    return ItemReader(request.app.state.pool)


async def get_slots(request: Request):
    return request.app.state.model_slots


Slots = Annotated[asyncio.Semaphore | None, Depends(get_slots)]


async def run_model(service, item, slots):
    if slots is not None:
        try:
            async with asyncio.timeout(model.MODEL_QUEUE_TIMEOUT_S):
                await slots.acquire()
        except TimeoutError:
            metrics.model_rejected.inc()
            raise HTTPException(
                503, "Model busy. Try /async_predict", headers={"Retry-After": "1"}
            ) from None
    try:
        with metrics.model_in_flight.track_inprogress():
            return await model.predict(service, item)
    except TimeoutError:
        raise HTTPException(503, "Model timed out. Try /async_predict") from None
    finally:
        if slots is not None:
            slots.release()


@router.post(
    "/predict",
    response_model=bool,
    summary="Predict whether an advertisement has violations",
    description="Returns true if the seller is unverified and there are no images.",
    responses={
        400: {"model": ValidationErrorResponse, "description": "Invalid request"},
        503: {"model": ErrorResponse, "description": "Dependency unavailable"},
        500: {"model": ErrorResponse, "description": "Internal server error"},
    },
)
async def predict(
    background_tasks: BackgroundTasks,
    slots: Slots,
    item: PredictionRequest,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    result = await run_model(service, item, slots)
    background_tasks.add_task(write_prediction, item.item_id, result, "/predict")
    return result


@router.post(
    "/simple_predict",
    response_model=bool,
    summary="Predict violations by item ID",
    responses={
        400: {"model": ValidationErrorResponse, "description": "Invalid request"},
        404: {"model": ErrorResponse, "description": "Item not found"},
        503: {"model": ErrorResponse, "description": "Dependency unavailable"},
        500: {"model": ErrorResponse, "description": "Internal server error"},
    },
)
async def simple_predict(
    background_tasks: BackgroundTasks,
    slots: Slots,
    request: SimplePredictionRequest,
    items: Annotated[ItemReader, Depends(get_items_repository)],
    redis: Annotated[cache.Redis, Depends(cache.get_cache)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    item = await items.get_for_prediction(request.item_id)
    if item is None:
        raise HTTPException(status_code=404, detail="Item not found")
    key = f"prediction:{item.item_id}:{int(item.is_verified_seller)}:{item.images_qty}"
    result = await cache.lookup(redis, key)
    if result is None:
        result = await run_model(service, item, slots)
        await cache.store(redis, key, result)
    background_tasks.add_task(write_prediction, item.item_id, result, "/simple_predict")
    return result


Connection = Annotated[asyncpg.Connection, Depends(get_connection)]
task_errors = {400: {"model": ValidationErrorResponse}, 404: {"model": ErrorResponse}}


@router.post("/async_predict", responses=task_errors)
async def async_predict(request: SimplePredictionRequest, connection: Connection):
    task_id = await tasks.enqueue(connection, request.item_id)
    if task_id is None:
        raise HTTPException(status_code=404, detail="Item not found")
    logging.getLogger(__name__).info("Enqueued task %s", task_id)
    return {"task_id": task_id, "status": "pending"}


@router.get("/moderation_result/{task_id}", responses=task_errors)
async def moderation_result(
    task_id: Annotated[int, Path(gt=0, le=2_147_483_647)],
    connection: Connection,
) -> ModerationResult:
    row = await tasks.get_result(connection, task_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return ModerationResult(**row)


@router.post("/close", responses=task_errors)
async def close(request: SimplePredictionRequest, connection: Connection):
    item_id = await connection.fetchval(
        "UPDATE items SET is_closed = TRUE WHERE id = $1 RETURNING id", request.item_id
    )
    if item_id is None:
        raise HTTPException(404, "Item not found")
    return {"item_id": item_id, "status": "closed"}
