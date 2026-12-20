import asyncio
import json
from unittest.mock import AsyncMock

import pytest
from prometheus_client import REGISTRY

from main import app
from routers.predict import get_items_repository
from schemas.prediction import PredictionRequest
from services import model


def sample(name):
    return REGISTRY.get_sample_value(name)


def test_trace_id(client, payload, audit_path):
    headers = {"X-Request-ID": "trace-123"}
    result = client.post("/predict", json=payload, headers=headers)
    assert result.headers["X-Request-ID"] == "trace-123"
    assert json.loads(audit_path.read_text())["trace_id"] == "trace-123"
    first = client.get("/").headers["X-Request-ID"]
    second = client.get("/").headers["X-Request-ID"]
    assert first and first != second
    assert "trace_id" not in client.get("/metrics").text


def test_trace_on_error(client, payload, monkeypatch):
    monkeypatch.setattr(model, "predict", AsyncMock(side_effect=RuntimeError))
    response = client.post(
        "/predict", json=payload, headers={"X-Request-ID": "failure"}
    )
    assert response.status_code == 500
    assert response.headers["X-Request-ID"] == "failure"


@pytest.mark.parametrize("path", ["/predict", "/simple_predict"])
def test_shed_load(client, payload, monkeypatch, path):
    reader = AsyncMock()
    reader.get_for_prediction.return_value = PredictionRequest(**payload)
    app.dependency_overrides[get_items_repository] = lambda: reader
    monkeypatch.setattr(app.state, "model_slots", asyncio.Semaphore(0))
    monkeypatch.setattr(model, "MODEL_QUEUE_TIMEOUT_S", 0.005)
    before = sample("model_rejected_total")
    active = sample("model_in_flight")
    body = payload if path == "/predict" else {"item_id": 10}
    response = client.post(path, json=body)
    assert response.status_code == 503
    assert response.headers["Retry-After"] == "1"
    assert sample("model_rejected_total") - before == 1
    assert sample("model_in_flight") == active


def test_release_on_failure(client, payload, monkeypatch):
    slots = asyncio.Semaphore(1)
    monkeypatch.setattr(app.state, "model_slots", slots)
    before = sample("model_in_flight")

    async def fail(service, item):
        assert slots.locked()
        assert sample("model_in_flight") - before == 1
        raise TimeoutError

    monkeypatch.setattr(model, "predict", fail)
    assert client.post("/predict", json=payload).status_code == 503
    assert not slots.locked()
    assert sample("model_in_flight") == before


def test_shared_limit_and_cache(client, payload, monkeypatch, redis_client):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    started = Event()
    release = Event()
    reader = AsyncMock()
    reader.get_for_prediction.return_value = PredictionRequest(**payload)
    app.dependency_overrides[get_items_repository] = lambda: reader
    monkeypatch.setattr(app.state, "model_slots", asyncio.Semaphore(1))
    monkeypatch.setattr(model, "MODEL_QUEUE_TIMEOUT_S", 0.01)

    async def hold(service, item):
        started.set()
        await asyncio.to_thread(release.wait, 2)
        return True

    monkeypatch.setattr(model, "predict", hold)
    with ThreadPoolExecutor(max_workers=1) as executor:
        first = executor.submit(client.post, "/predict", json=payload)
        try:
            assert started.wait(1)
            body = {"item_id": payload["item_id"]}
            assert client.post("/simple_predict", json=body).status_code == 503
            redis_client.get.return_value = b"1"
            assert client.post("/simple_predict", json=body).status_code == 200
        finally:
            release.set()
        assert first.result().status_code == 200
