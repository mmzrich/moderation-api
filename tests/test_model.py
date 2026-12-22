import asyncio
from unittest.mock import Mock

import pytest
from prometheus_client import REGISTRY

from schemas.prediction import PredictionRequest
from services.model import Model, ModelUnavailable

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


async def test_default_model_applies_moderation_rule(payload):
    payload["images_qty"] = 0
    model = Model(delay=0, error_rate=0)

    assert await model.predict(PredictionRequest(**payload)) is True


async def test_model_accepts_sync_predictor(payload):
    item = PredictionRequest(**payload)
    default_predictor = Mock(return_value=False)
    override = Mock(return_value=True)
    model = Model(default_predictor, delay=0, error_rate=0)

    assert await model.predict(item) is False
    assert await model.predict(item, predictor=override) is True
    default_predictor.assert_called_once_with(item)
    override.assert_called_once_with(item)


async def test_model_timeout_and_slot_recovery(payload):
    item = PredictionRequest(**payload)
    model = Model(delay=1, timeout=0.01, queue_timeout=0.1, concurrency=1, error_rate=0)
    labels = {"outcome": "timeout"}
    before = REGISTRY.get_sample_value("model_calls_total", labels) or 0

    with pytest.raises(ModelUnavailable, match="timed out") as error:
        await model.predict(item)

    assert error.value.retry_after is None
    assert REGISTRY.get_sample_value("model_calls_total", labels) == before + 1
    assert REGISTRY.get_sample_value("model_in_flight") == 0
    model.delay = 0
    assert await model.predict(item) is False


async def test_model_can_simulate_an_unavailable_dependency(payload):
    model = Model(delay=0, error_rate=1)

    with pytest.raises(ModelUnavailable, match="unavailable") as error:
        await model.predict(PredictionRequest(**payload))
    assert error.value.retry_after is None


async def test_bulkhead_exposes_active_and_rejected_calls(payload, monkeypatch):
    model = Model(concurrency=1, queue_timeout=0.01, timeout=1)
    item = PredictionRequest(**payload)
    started = asyncio.Event()
    release = asyncio.Event()

    async def blocked_inference(_item, _predictor):
        started.set()
        await release.wait()
        return False

    monkeypatch.setattr(model, "_infer", blocked_inference)
    before = REGISTRY.get_sample_value("model_rejected_total")
    first = asyncio.create_task(model.predict(item))
    try:
        await asyncio.wait_for(started.wait(), timeout=1)
        assert REGISTRY.get_sample_value("model_in_flight") == 1
        with pytest.raises(ModelUnavailable, match="overloaded") as error:
            await model.predict(item)
        assert error.value.retry_after == 1
        assert REGISTRY.get_sample_value("model_rejected_total") == before + 1
    finally:
        release.set()
        assert await first is False
    assert REGISTRY.get_sample_value("model_in_flight") == 0
