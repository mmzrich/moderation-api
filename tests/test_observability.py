from unittest.mock import AsyncMock

import pytest
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from database import get_connection
from main import app
from routers.predict import get_items_repository
from schemas.prediction import PredictionRequest
from services import model


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0


def test_route_template(client):
    db = AsyncMock()
    db.fetchrow.return_value = None
    app.dependency_overrides[get_connection] = lambda: db
    labels = {"method": "GET", "path": "/moderation_result/{task_id}", "status": "404"}
    before = sample("http_requests_total", **labels)
    for task in (1, 2):
        assert client.get(f"/moderation_result/{task}").status_code == 404
        assert (
            REGISTRY.get_sample_value(
                "http_requests_total", dict(labels, path=f"/moderation_result/{task}")
            )
            is None
        )
    assert sample("http_requests_total", **labels) - before == 2


def test_unmatched(client):
    labels = {"method": "GET", "path": "unmatched", "status": "404"}
    before = sample("http_requests_total", **labels)
    assert client.get("/unknown/42").status_code == 404
    assert sample("http_requests_total", **labels) - before == 1


def test_unexpected_error(client, payload, monkeypatch):
    labels = {"method": "POST", "path": "/predict", "status": "500"}
    before = sample("http_requests_total", **labels)
    active = sample("http_in_flight_requests")
    monkeypatch.setattr(model, "predict", AsyncMock(side_effect=RuntimeError))
    assert client.post("/predict", json=payload).status_code == 500
    assert sample("http_requests_total", **labels) - before == 1
    assert sample("http_in_flight_requests") == active


@pytest.fixture
def items(payload):
    reader = AsyncMock()
    reader.get_for_prediction.return_value = PredictionRequest(**payload)
    app.dependency_overrides[get_items_repository] = lambda: reader
    return reader


@pytest.mark.parametrize("path", ["/predict", "/simple_predict"])
def test_model_timeout(client, items, path, payload, monkeypatch):
    monkeypatch.setattr(model, "MODEL_DELAY_MIN_S", 0.05)
    monkeypatch.setattr(model, "MODEL_DELAY_MAX_S", 0.05)
    monkeypatch.setattr(model, "MODEL_TIMEOUT_S", 0.005)
    before = sample("model_predictions_total", result="timeout")
    body = payload if path == "/predict" else {"item_id": 10}
    response = client.post(path, json=body)
    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert sample("model_predictions_total", result="timeout") - before == 1


def test_model_error(client, payload, monkeypatch):
    monkeypatch.setattr(model, "MODEL_FAILURE_RATE", 1)
    before = sample("model_predictions_total", result="error")
    assert client.post("/predict", json=payload).status_code == 503
    assert sample("model_predictions_total", result="error") - before == 1


@pytest.mark.parametrize("method", ["get", "set"])
def test_redis_failure(client, items, redis_client, method):
    getattr(redis_client, method).side_effect = ConnectionError("offline")
    before = sample("cache_requests_total", result="error")
    assert client.post("/simple_predict", json={"item_id": 10}).status_code == 200
    assert sample("cache_requests_total", result="error") - before == 1


def test_cache_hit(client, items, redis_client, monkeypatch):
    redis_client.get.return_value = b"0"
    monkeypatch.setattr(model, "MODEL_FAILURE_RATE", 1)
    before = sample("cache_requests_total", result="hit")
    response = client.post("/simple_predict", json={"item_id": 10})
    assert response.json() is False
    assert sample("cache_requests_total", result="hit") - before == 1


@pytest.mark.parametrize(
    "postgres,redis,status,code",
    [
        (True, True, "ok", 200),
        (False, True, "unavailable", 503),
        (True, False, "degraded", 200),
        (False, False, "unavailable", 503),
    ],
)
def test_health(client, monkeypatch, postgres, redis, status, code):
    pool = AsyncMock()
    pool.acquire.return_value = AsyncMock()
    if not postgres:
        pool.acquire.side_effect = TimeoutError
    cache = AsyncMock()
    if not redis:
        cache.ping.side_effect = ConnectionError
    monkeypatch.setattr(app.state, "pool", pool)
    monkeypatch.setattr(app.state, "redis", cache)
    assert client.get("/health/live").status_code == 200
    pool.acquire.assert_not_awaited()
    cache.ping.assert_not_awaited()
    response = client.get("/health/ready")
    assert response.status_code == code
    assert response.json()["status"] == status
    if not redis and postgres:
        assert response.json()["dependency"] == "redis"
    metrics = client.get("/metrics").text
    for path in ("/metrics", "/health/live", "/health/ready"):
        assert f'path="{path}"' not in metrics


def test_pool_timeout(client, monkeypatch):
    pool = AsyncMock()
    pool.acquire.side_effect = TimeoutError
    monkeypatch.setattr(app.state, "pool", pool)
    response = client.post("/simple_predict", json={"item_id": 10})
    assert response.status_code == 503
    pool.acquire.assert_awaited_once_with(timeout=0.25)


def test_release_before_inference(client, payload, monkeypatch):
    pool = AsyncMock()
    pool.acquire.return_value.fetchrow.return_value = payload
    monkeypatch.setattr(app.state, "pool", pool)

    async def predict(service, item):
        pool.release.assert_awaited_once_with(pool.acquire.return_value)
        return True

    monkeypatch.setattr(model, "predict", predict)
    response = client.post("/simple_predict", json={"item_id": payload["item_id"]})
    assert response.status_code == 200
