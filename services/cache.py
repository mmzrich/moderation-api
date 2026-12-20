import logging
import os

from fastapi import Request
from redis.asyncio import Redis
from redis.exceptions import RedisError

import metrics

logger = logging.getLogger(__name__)
TTL = int(os.getenv("CACHE_TTL_S", "300"))


def create_client():
    return Redis.from_url(
        os.getenv("REDIS_URL", "redis://localhost:6379"),
        socket_connect_timeout=0.15,
        socket_timeout=0.15,
    )


async def get_cache(request: Request):
    return request.app.state.redis


async def store(client, key, result):
    try:
        await client.set(key, int(result), ex=TTL)
    except (RedisError, OSError) as exc:
        metrics.cache.labels("error").inc()
        logger.warning("Redis write failed: %s", exc)


async def lookup(client, key):
    try:
        value = await client.get(key)
    except (RedisError, OSError) as exc:
        metrics.cache.labels("error").inc()
        logger.warning("Redis read failed: %s", exc)
        return None
    hit = value in (b"0", b"1")
    metrics.cache.labels("hit" if hit else "miss").inc()
    return value == b"1" if hit else None
