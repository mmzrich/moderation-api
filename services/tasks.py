import logging
from uuid import UUID, uuid4

import asyncpg

from repositories.tasks import TasksRepository
from settings import settings

logger = logging.getLogger(__name__)


class ItemNotFound(Exception):
    pass


async def submit(pool: asyncpg.Pool, item_id: int, trace_id: str) -> UUID:
    task_id = uuid4()
    async with pool.acquire(timeout=settings.db_timeout) as connection:
        async with connection.transaction():
            repository = TasksRepository(connection)
            if not await repository.lock_open_item(item_id):
                raise ItemNotFound(item_id)
            await repository.create(task_id, item_id)
            await repository.enqueue(task_id, item_id, trace_id)
    logger.info(
        "Moderation submitted", extra={"task_id": str(task_id), "item_id": item_id}
    )
    return task_id


async def get_result(pool: asyncpg.Pool, task_id: UUID) -> dict | None:
    async with pool.acquire(timeout=settings.db_timeout) as connection:
        row = await TasksRepository(connection).get(task_id)
        return dict(row) if row is not None else None


async def audit_submission(pool: asyncpg.Pool, task_id: UUID, trace_id: str) -> None:
    await _audit(pool, task_id, trace_id, submitted=True)


async def audit_result(pool: asyncpg.Pool, task_id: UUID, trace_id: str) -> None:
    await _audit(pool, task_id, trace_id, submitted=False)


async def _audit(
    pool: asyncpg.Pool, task_id: UUID, trace_id: str, *, submitted: bool
) -> None:
    try:
        async with pool.acquire(timeout=settings.db_timeout) as connection:
            await TasksRepository(connection).audit(task_id, trace_id, submitted=submitted)
    except Exception:
        logger.exception("Could not audit moderation task_id=%s", task_id)
