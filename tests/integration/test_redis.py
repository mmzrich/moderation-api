import asyncio
import os
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from clients.redis import RedisStorage
from repositories.cache import PredictionCache
from schemas.prediction import PredictionRequest
from services.cached_predictions import CachedPredictionService
from services.model import Model

pytestmark = [pytest.mark.integration, pytest.mark.anyio]


@pytest.fixture
async def redis_storage():
    url = os.getenv("TEST_REDIS_URL")
    if not url:
        pytest.skip("Set TEST_REDIS_URL to run Redis integration tests")
    storage = RedisStorage(url, timeout=1)
    try:
        await storage.ping()
        yield storage
    finally:
        await storage.aclose()


@pytest.fixture
def namespace():
    return f"moderation:test:{uuid4().hex}"


async def test_storage_operations(redis_storage, namespace):
    try:
        assert await redis_storage.get(namespace) is None
        await redis_storage.set(namespace, "value", ttl=15)
        assert await redis_storage.get(namespace) == "value"
        assert await redis_storage.delete(namespace) == 1
        assert await redis_storage.get(namespace) is None
    finally:
        await redis_storage.delete(namespace)


async def test_prediction_cache_fill_hit_and_invalidation(redis_storage, namespace, payload):
    cache = PredictionCache(redis_storage, ttl=15, namespace=namespace)
    service = CachedPredictionService(cache, Model(delay=0, error_rate=0))
    item = PredictionRequest(**payload)
    load_item = AsyncMock(return_value=item)
    close_item = AsyncMock(return_value=True)
    try:
        assert await service.predict(item.item_id, load_item) is False
        assert await service.predict(item.item_id, load_item) is False
        load_item.assert_awaited_once_with(item.item_id)

        assert await service.close(item.item_id, close_item) is True
        assert await redis_storage.get(f"{namespace}:{item.item_id}") is None
        load_item.return_value = None
        assert await service.predict(item.item_id, load_item) is None
        assert load_item.await_count == 2
    finally:
        await cache.invalidate(item.item_id)


async def test_close_prevents_late_refill_even_after_a_new_reservation(redis_storage, namespace):
    cache = PredictionCache(redis_storage, ttl=15, namespace=namespace)
    try:
        previous = await cache.lookup(10)
        assert previous.reservation is not None
        await cache.invalidate(10)
        current = await cache.lookup(10)
        assert current.reservation is not None
        assert current.reservation != previous.reservation

        assert await cache.store(10, previous.reservation, True) is False
        assert await cache.store(10, current.reservation, False) is True
        assert (await cache.lookup(10)).value is False
    finally:
        await cache.invalidate(10)


async def test_prediction_expires(redis_storage, namespace):
    cache = PredictionCache(redis_storage, ttl=1, namespace=namespace)
    try:
        lookup = await cache.lookup(10)
        assert lookup.reservation is not None
        assert await cache.store(10, lookup.reservation, True) is True
        assert (await cache.lookup(10)).value is True

        await asyncio.sleep(1.05)

        assert (await cache.lookup(10)).value is None
    finally:
        await cache.invalidate(10)
