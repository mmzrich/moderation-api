from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

from main import app


@pytest.fixture
def payload() -> dict:
    return {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 10,
        "name": "Велосипед",
        "description": "Городской велосипед в хорошем состоянии",
        "category": 2,
        "images_qty": 1,
    }


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr("main.configure_logging", lambda process: None)
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client
    app.dependency_overrides.clear()


@pytest.fixture(autouse=True)
def audit_path(tmp_path, monkeypatch):
    path = tmp_path / "predictions.jsonl"
    monkeypatch.setattr("services.audit.AUDIT_PATH", path)
    return path


@pytest.fixture(autouse=True)
def redis_client(monkeypatch):
    from services import cache, model

    monkeypatch.setattr(model, "MODEL_DELAY_MIN_S", 0)
    monkeypatch.setattr(model, "MODEL_DELAY_MAX_S", 0)
    monkeypatch.setattr(model, "MODEL_FAILURE_RATE", 0)
    monkeypatch.setattr(model, "MODEL_TIMEOUT_S", 3)
    client = AsyncMock()
    client.get.return_value = None
    app.dependency_overrides[cache.get_cache] = lambda: client
    yield client
    app.dependency_overrides.pop(cache.get_cache, None)
