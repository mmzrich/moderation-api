"""Prediction endpoint and its dependencies."""

from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException

from database import get_connection
from repositories.items import ItemsRepository
from repositories.predictions import InMemoryPredictionRepository
from schemas.prediction import (
    ErrorResponse,
    PredictionRequest,
    SimplePredictionRequest,
    ValidationErrorResponse,
)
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
    item: PredictionRequest,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    return service.predict(item)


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
    request: SimplePredictionRequest,
    items: Annotated[ItemsRepository, Depends(get_items_repository)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    item = await items.get_for_prediction(request.item_id)
    if item is None:
        raise HTTPException(status_code=404, detail="Item not found")
    return service.predict(item)
