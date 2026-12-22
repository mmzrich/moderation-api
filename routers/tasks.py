import logging
from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

import asyncpg
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from pydantic import BaseModel

from database import get_pool
from observability.logging import trace_id
from schemas.prediction import ErrorResponse, SimplePredictionRequest, ValidationErrorResponse
from services import tasks

router = APIRouter()
logger = logging.getLogger(__name__)
Pool = Annotated[asyncpg.Pool, Depends(get_pool)]
errors = {
    400: {"model": ValidationErrorResponse},
    404: {"model": ErrorResponse},
    503: {"model": ErrorResponse},
}


class TaskAccepted(BaseModel):
    task_id: UUID
    status: Literal["pending"] = "pending"


class ModerationResult(BaseModel):
    task_id: UUID
    item_id: int
    status: Literal["pending", "completed", "failed"]
    has_violations: bool | None
    error: str | None
    created_at: datetime
    updated_at: datetime


@router.post("/async_predict", status_code=202, responses=errors)
async def async_predict(
    request: SimplePredictionRequest, background: BackgroundTasks, pool: Pool
) -> TaskAccepted:
    current = trace_id.get()
    try:
        task_id = await tasks.submit(pool, request.item_id, current)
    except tasks.ItemNotFound:
        raise HTTPException(status_code=404, detail="Item not found") from None
    logger.info("task_accepted", extra={"task_id": task_id, "item_id": request.item_id})
    background.add_task(tasks.audit_submission, pool, task_id, current)
    return TaskAccepted(task_id=task_id)


@router.get("/moderation_result/{task_id}", responses=errors)
async def moderation_result(task_id: UUID, background: BackgroundTasks, pool: Pool) -> ModerationResult:
    result = await tasks.get_result(pool, task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Task not found")
    if result["status"] != "pending":
        background.add_task(tasks.audit_result, pool, task_id, trace_id.get())
    return ModerationResult(**result)
