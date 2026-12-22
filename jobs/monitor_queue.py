import asyncio
import logging
import os

import asyncpg
from prometheus_client import Gauge

from database import create_pool
from observability.logging import configure_logging
from repositories.tasks import OutboxRepository, TasksRepository
from settings import settings

logger = logging.getLogger(__name__)
JOBS_PENDING = Gauge("moderation_jobs_pending", "Pending moderation tasks")
JOBS_STUCK = Gauge("moderation_jobs_stuck", "Pending tasks past the age threshold")


async def collect_queue_stats(pool: asyncpg.Pool, stuck_seconds: int) -> dict:
    if stuck_seconds < 1:
        raise ValueError("QUEUE_STUCK_SECONDS must be positive")
    async with pool.acquire(timeout=settings.db_timeout) as connection:
        pending = await TasksRepository(connection).queue_stats(stuck_seconds)
        outbox = await OutboxRepository(connection).stats()
    JOBS_PENDING.set(pending["pending"])
    JOBS_STUCK.set(pending["stuck"])
    return {
        "pending": pending["pending"],
        "stuck": pending["stuck"],
        "unpublished": outbox["pending"],
        "oldest_outbox_age_seconds": float(outbox["oldest_age_seconds"]),
    }


async def main() -> None:
    configure_logging("monitor_queue")
    async with create_pool() as pool:
        stats = await collect_queue_stats(
            pool, int(os.getenv("QUEUE_STUCK_SECONDS", "300"))
        )
    log = logger.warning if stats["stuck"] else logger.info
    log(
        "Moderation queue pending=%d stuck=%d unpublished=%d oldest_outbox_age=%.1fs",
        stats["pending"],
        stats["stuck"],
        stats["unpublished"],
        stats["oldest_outbox_age_seconds"],
    )


if __name__ == "__main__":
    asyncio.run(main())
