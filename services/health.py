import asyncio

import asyncpg
from redis.exceptions import RedisError

from settings import settings


async def readiness(pool, redis) -> tuple[int, dict[str, str]]:
    async def postgres_ok() -> bool:
        try:
            async with pool.acquire(timeout=settings.db_timeout) as connection:
                await connection.execute("SELECT 1 FROM moderation_results LIMIT 0")
            return True
        except (OSError, TimeoutError, asyncpg.PostgresError):
            return False

    async def redis_ok() -> bool:
        try:
            return await redis.ping()
        except (OSError, TimeoutError, RedisError):
            return False

    postgres, cache = await asyncio.gather(postgres_ok(), redis_ok())
    status = "unavailable" if not postgres else "ready" if cache else "degraded"
    return (200 if postgres else 503), {
        "status": status,
        "postgres": "ok" if postgres else "unavailable",
        "redis": "ok" if cache else "unavailable",
    }
