"""Prediction endpoint and its dependencies."""

from typing import Annotated

import asyncpg
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path

from database import get_connection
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
from services.audit import write_prediction
from services.moderation import ModerationService

router = APIRouter()
repository = InMemoryPredictionRepository()


def get_moderation_service() -> ModerationService:
    return ModerationService(repository)


def get_items_repository(
    connection: Annotated[asyncpg.Connection, Depends(get_connection)],
) -> ItemsRepository:
    return ItemsRepository(connection)


@router.post(
    "/predict",
    response_model=bool,
    summary="Predict whether an advertisement has violations",
    description="Returns true if the seller is unverified and there are no images.",
    responses={
        400: {"model": ValidationErrorResponse, "description": "Invalid request"},
        500: {"model": ErrorResponse, "description": "Internal server error"},
    },
)
async def predict(
    background_tasks: BackgroundTasks,
    item: PredictionRequest,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    result = service.predict(item)
    background_tasks.add_task(write_prediction, item.item_id, result, "/predict")
    return result


@router.post(
    "/simple_predict",
    response_model=bool,
    summary="Predict violations by item ID",
    responses={
        400: {"model": ValidationErrorResponse, "description": "Invalid request"},
        404: {"model": ErrorResponse, "description": "Item not found"},
        500: {"model": ErrorResponse, "description": "Internal server error"},
    },
)
async def simple_predict(
    background_tasks: BackgroundTasks,
    request: SimplePredictionRequest,
    items: Annotated[ItemsRepository, Depends(get_items_repository)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    item = await items.get_for_prediction(request.item_id)
    if item is None:
        raise HTTPException(status_code=404, detail="Item not found")
    result = service.predict(item)
    background_tasks.add_task(write_prediction, item.item_id, result, "/simple_predict")
    return result


Connection = Annotated[asyncpg.Connection, Depends(get_connection)]
task_errors = {400: {"model": ValidationErrorResponse}, 404: {"model": ErrorResponse}}


@router.post("/async_predict", responses=task_errors)
async def async_predict(request: SimplePredictionRequest, connection: Connection):
    task_id = await tasks.enqueue(connection, request.item_id)
    if task_id is None:
        raise HTTPException(status_code=404, detail="Item not found")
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
