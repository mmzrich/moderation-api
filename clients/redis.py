import asyncio
from collections.abc import Awaitable
from typing import TypeVar

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

T = TypeVar("T")


class RedisStorage:
    def __init__(self, url: str, timeout: float) -> None:
        self.timeout = timeout
        self.client = Redis.from_url(
            url,
            decode_responses=True,
            socket_connect_timeout=timeout,
            socket_timeout=timeout,
            retry=Retry(NoBackoff(), retries=0),
        )

    async def _run(self, operation: Awaitable[T]) -> T:
        return await asyncio.wait_for(operation, timeout=self.timeout)

    async def get(self, key: str) -> str | None:
        return await self._run(self.client.get(key))

    async def set(self, key: str, value: str, ttl: int) -> None:
        await self._run(self.client.set(key, value, ex=ttl))

    async def delete(self, key: str) -> int:
        return await self._run(self.client.delete(key))

    async def eval(self, script: str, key: str, *args: str | int) -> str | int:
        return await self._run(self.client.eval(script, 1, key, *args))

    async def ping(self) -> bool:
        return await self._run(self.client.ping())

    async def aclose(self) -> None:
        await self.client.aclose()
