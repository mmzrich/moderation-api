"""Prediction endpoint and its dependencies."""

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request

from repositories.items import ItemsReader
from schemas.prediction import (
    ErrorResponse,
    PredictionRequest,
    SimplePredictionRequest,
    ValidationErrorResponse,
)
from services.moderation import ModerationService
from services.cached_predictions import CachedPredictionService
from services.model import Model

router = APIRouter()


def get_moderation_service() -> ModerationService:
    return ModerationService()


def get_items_repository(request: Request) -> ItemsReader:
    return ItemsReader(request.app.state.pool)


def get_model(request: Request) -> Model:
    return request.app.state.model


def get_cached_service(request: Request) -> CachedPredictionService:
    return request.app.state.cached


@router.post(
    "/predict",
    response_model=bool,
    summary="Predict whether an advertisement has violations",
    description="Returns true if the seller is unverified and there are no images.",
    responses={
        400: {"model": ValidationErrorResponse, "description": "Invalid request"},
        500: {"model": ErrorResponse, "description": "Internal server error"},
        503: {"model": ErrorResponse, "description": "Model unavailable"},
    },
)
async def predict(
    item: PredictionRequest,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
    model: Annotated[Model, Depends(get_model)],
) -> bool:
    return await model.predict(item, predictor=service.predict)


@router.post(
    "/simple_predict",
    response_model=bool,
    summary="Predict violations by item ID",
    responses={
        400: {"model": ValidationErrorResponse, "description": "Invalid request"},
        404: {"model": ErrorResponse, "description": "Item not found"},
        500: {"model": ErrorResponse, "description": "Internal server error"},
        503: {"model": ErrorResponse, "description": "Model or storage unavailable"},
    },
)
async def simple_predict(
    request: SimplePredictionRequest,
    items: Annotated[ItemsReader, Depends(get_items_repository)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
    cached: Annotated[CachedPredictionService, Depends(get_cached_service)],
) -> bool:
    result = await cached.predict(request.item_id, items.get_for_prediction, predictor=service.predict)
    if result is None:
        raise HTTPException(status_code=404, detail="Item not found")
    return result


@router.post(
    "/close",
    status_code=204,
    responses={
        400: {"model": ValidationErrorResponse},
        404: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def close(
    request: SimplePredictionRequest,
    items: Annotated[ItemsReader, Depends(get_items_repository)],
    cached: Annotated[CachedPredictionService, Depends(get_cached_service)],
) -> None:
    if not await cached.close(request.item_id, items.close):
        raise HTTPException(status_code=404, detail="Item not found")
