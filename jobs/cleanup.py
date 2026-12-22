import asyncio
import logging
import os

import asyncpg

from database import create_pool
from observability.logging import configure_logging
from repositories.tasks import TasksRepository
from settings import settings

logger = logging.getLogger(__name__)


async def cleanup(pool: asyncpg.Pool, retention_days: int) -> tuple[int, int] | None:
    if retention_days < 1:
        raise ValueError("CLEANUP_RETENTION_DAYS must be positive")
    async with pool.acquire(timeout=settings.db_timeout) as connection:
        async with connection.transaction():
            repository = TasksRepository(connection)
            if not await repository.try_cleanup_lock():
                return None
            return await repository.cleanup(retention_days)


async def main() -> None:
    configure_logging("cleanup")
    async with create_pool() as pool:
        removed = await cleanup(pool, int(os.getenv("CLEANUP_RETENTION_DAYS", "7")))
    if removed is None:
        logger.info("Cleanup already running")
    else:
        logger.info("Cleanup removed outbox=%d processed_events=%d", *removed)


if __name__ == "__main__":
    asyncio.run(main())
