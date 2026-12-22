from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from redis.exceptions import ConnectionError

from main import app
from observability.logging import trace_id
from routers import tasks as routes
from routers.predict import get_items_repository, get_model
from services.model import Model, ModelUnavailable


def test_submit_propagates_trace_id(client, monkeypatch):
    task_id = uuid4()

    async def submit(pool, item_id, current):
        assert item_id == 10
        assert current == trace_id.get() == "moderation-42"
        return task_id

    audit = AsyncMock()
    monkeypatch.setattr(routes.tasks, "submit", submit)
    monkeypatch.setattr(routes.tasks, "audit_submission", audit)
    response = client.post("/async_predict", json={"item_id": 10}, headers={"X-Trace-Id": "moderation-42"})

    assert response.status_code == 202
    assert response.json() == {"task_id": str(task_id), "status": "pending"}
    assert response.headers["X-Trace-Id"] == "moderation-42"
    audit.assert_awaited_once_with(app.state.pool, task_id, "moderation-42")


def test_get_result_schedules_audit(client, monkeypatch):
    task_id = uuid4()
    now = datetime.now(timezone.utc)
    row = dict(task_id=task_id, item_id=10, status="completed", has_violations=False,
               error=None, created_at=now, updated_at=now)
    monkeypatch.setattr(routes.tasks, "get_result", AsyncMock(return_value=row))
    audit = AsyncMock()
    monkeypatch.setattr(routes.tasks, "audit_result", audit)

    response = client.get(f"/moderation_result/{task_id}")

    assert response.status_code == 200
    assert response.json()["has_violations"] is False
    audit.assert_awaited_once_with(app.state.pool, task_id, response.headers["X-Trace-Id"])


def test_missing_task(client, monkeypatch):
    monkeypatch.setattr(routes.tasks, "get_result", AsyncMock(return_value=None))
    assert client.get(f"/moderation_result/{uuid4()}").status_code == 404


def test_missing_advertisement_cannot_be_submitted(client, monkeypatch):
    monkeypatch.setattr(routes.tasks, "submit", AsyncMock(side_effect=routes.tasks.ItemNotFound))
    assert client.post("/async_predict", json={"item_id": 10}).status_code == 404


@pytest.mark.parametrize("found,status", [(True, 204), (False, 404)])
def test_close(client, found, status):
    close = AsyncMock(return_value=found)
    app.dependency_overrides[get_items_repository] = lambda: type("Items", (), {"close": close})()

    assert client.post("/close", json={"item_id": 10}).status_code == status
    close.assert_awaited_once_with(10)


def test_model_timeout_and_retry_after(client, payload):
    app.dependency_overrides[get_model] = lambda: Model(delay=0.1, timeout=0.01)
    assert client.post("/predict", json=payload).status_code == 503

    busy = AsyncMock(side_effect=ModelUnavailable("Model overloaded", retry_after=1))
    app.dependency_overrides[get_model] = lambda: type("Model", (), {"predict": busy})()
    response = client.post("/predict", json=payload)

    assert response.status_code == 503
    assert response.headers["Retry-After"] == "1"


@pytest.mark.parametrize("postgres,cache,status,health", [
    (True, True, 200, "ready"),
    (True, False, 200, "degraded"),
    (False, True, 503, "unavailable"),
])
def test_readiness(client, monkeypatch, postgres, cache, status, health):
    @asynccontextmanager
    async def acquire(timeout):
        if not postgres:
            raise TimeoutError
        yield type("Connection", (), {"execute": AsyncMock()})()

    monkeypatch.setattr(app.state, "pool", SimpleNamespace(acquire=acquire))
    monkeypatch.setattr(app.state.redis, "ping", AsyncMock(return_value=True) if cache else AsyncMock(side_effect=ConnectionError))

    response = client.get("/health/ready")

    assert response.status_code == status
    assert response.json()["status"] == health
    assert client.get("/health/live").status_code == 200


def test_metrics_use_route_template(client, monkeypatch):
    monkeypatch.setattr(routes.tasks, "get_result", AsyncMock(return_value=None))
    task_id = uuid4()
    client.get(f"/moderation_result/{task_id}")
    body = client.get("/metrics").text

    assert 'route="/moderation_result/{task_id}"' in body
    assert str(task_id) not in body
