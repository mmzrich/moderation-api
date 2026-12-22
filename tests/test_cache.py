from unittest.mock import AsyncMock

import pytest
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from clients.redis import RedisStorage
from repositories.cache import PredictionCache
from schemas.prediction import PredictionRequest
from services.cached_predictions import CachedPredictionService
from services.model import Model

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def storage():
    return AsyncMock(spec=RedisStorage)


@pytest.fixture
def model():
    return AsyncMock(spec=Model)


@pytest.fixture
def service(storage, model):
    return CachedPredictionService(PredictionCache(storage, ttl=120), model)


@pytest.mark.parametrize(("cached", "result"), [("0", False), ("1", True)])
async def test_hit_skips_postgres_and_model(service, storage, model, cached, result):
    storage.eval.return_value = cached
    load_item = AsyncMock()
    before = REGISTRY.get_sample_value("cache_requests_total", {"outcome": "hit"}) or 0

    assert await service.predict(10, load_item) is result

    load_item.assert_not_awaited()
    model.predict.assert_not_awaited()
    assert REGISTRY.get_sample_value("cache_requests_total", {"outcome": "hit"}) == before + 1


async def test_miss_loads_and_stores_prediction(service, storage, model, payload):
    storage.eval.side_effect = ["pending:a", 1]
    model.predict.return_value = False
    item = PredictionRequest(**payload)
    load_item = AsyncMock(return_value=item)

    assert await service.predict(item.item_id, load_item) is False

    load_item.assert_awaited_once_with(item.item_id)
    model.predict.assert_awaited_once_with(item, predictor=None)
    assert storage.eval.await_count == 2
    assert storage.eval.await_args.args[1:] == (
        f"moderation:prediction:v1:{item.item_id}", "pending:a", "0", 120
    )


async def test_missing_item_is_not_cached_as_a_prediction(service, storage, model):
    storage.eval.return_value = "pending:a"
    load_item = AsyncMock(return_value=None)

    assert await service.predict(10, load_item) is None

    load_item.assert_awaited_once_with(10)
    model.predict.assert_not_awaited()
    storage.eval.assert_awaited_once()


@pytest.mark.parametrize("reason", [ConnectionError("unavailable"), TimeoutError()])
async def test_read_error_falls_back_to_postgres(service, storage, model, payload, reason):
    storage.eval.side_effect = reason
    model.predict.return_value = True
    item = PredictionRequest(**payload)
    load_item = AsyncMock(return_value=item)

    assert await service.predict(item.item_id, load_item) is True

    load_item.assert_awaited_once_with(item.item_id)
    storage.eval.assert_awaited_once()


async def test_write_error_keeps_successful_prediction(service, storage, model, payload):
    storage.eval.side_effect = ["pending:a", ConnectionError("unavailable")]
    model.predict.return_value = False
    item = PredictionRequest(**payload)

    assert await service.predict(item.item_id, AsyncMock(return_value=item)) is False


async def test_close_invalidates_after_database_success(service, storage):
    close_item = AsyncMock(return_value=True)

    async def delete(key):
        close_item.assert_awaited_once_with(10)
        assert key == "moderation:prediction:v1:10"

    storage.delete.side_effect = delete

    assert await service.close(10, close_item) is True
    storage.delete.assert_awaited_once()


async def test_close_handles_unavailable_redis(service, storage):
    storage.delete.side_effect = ConnectionError("unavailable")

    assert await service.close(10, AsyncMock(return_value=True)) is True


async def test_close_missing_item_skips_invalidation(service, storage):
    assert await service.close(10, AsyncMock(return_value=False)) is False
    storage.delete.assert_not_awaited()
