import asyncio
from dataclasses import dataclass
from uuid import uuid4

from prometheus_client import Counter
from redis.exceptions import RedisError

from clients.redis import RedisStorage

cache_requests = Counter(
    "cache_requests_total", "Prediction cache lookups", ["outcome"]
)
cache_operations = Counter(
    "cache_operations_total", "Prediction cache mutations", ["operation", "outcome"]
)

# A missing result gets a unique reservation. Deleting the key invalidates the
# reservation too, so a prediction already in flight cannot refill it.
_LOOKUP = """
local current = redis.call('GET', KEYS[1])
if current then
    return current
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
return ARGV[1]
"""

_STORE = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
    return 0
end
redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
return 1
"""

_REDIS_ERRORS = (RedisError, OSError, asyncio.TimeoutError)


@dataclass(frozen=True)
class CacheLookup:
    value: bool | None = None
    reservation: str | None = None


class PredictionCache:
    def __init__(
        self, storage: RedisStorage, ttl: int, namespace: str = "moderation:prediction:v1"
    ) -> None:
        self.storage = storage
        self.ttl = ttl
        self.namespace = namespace

    def _key(self, item_id: int) -> str:
        return f"{self.namespace}:{item_id}"

    async def lookup(self, item_id: int) -> CacheLookup:
        try:
            value = await self.storage.eval(
                _LOOKUP, self._key(item_id), f"pending:{uuid4().hex}", self.ttl
            )
        except _REDIS_ERRORS:
            cache_requests.labels(outcome="error").inc()
            return CacheLookup()
        if value in ("0", "1"):
            cache_requests.labels(outcome="hit").inc()
            return CacheLookup(value=value == "1")
        cache_requests.labels(outcome="miss").inc()
        return CacheLookup(reservation=str(value))

    async def store(self, item_id: int, reservation: str, value: bool) -> bool:
        try:
            stored = await self.storage.eval(
                _STORE, self._key(item_id), reservation, "1" if value else "0", self.ttl
            )
        except _REDIS_ERRORS:
            cache_operations.labels(operation="write", outcome="error").inc()
            return False
        cache_operations.labels(
            operation="write", outcome="success" if stored else "stale"
        ).inc()
        return bool(stored)

    async def invalidate(self, item_id: int) -> None:
        try:
            await self.storage.delete(self._key(item_id))
        except _REDIS_ERRORS:
            cache_operations.labels(operation="invalidate", outcome="error").inc()
        else:
            cache_operations.labels(operation="invalidate", outcome="success").inc()
