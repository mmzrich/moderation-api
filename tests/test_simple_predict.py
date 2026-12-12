import json
from unittest.mock import AsyncMock, Mock

import pytest

from main import app
from routers.predict import get_items_repository
from schemas.prediction import PredictionRequest
from services.moderation import ModerationService


@pytest.fixture
def items_repository(payload):
    repository = Mock()
    repository.get_for_prediction = AsyncMock(
        return_value=PredictionRequest(**payload)
    )
    app.dependency_overrides[get_items_repository] = lambda: repository
    yield repository
    app.dependency_overrides.pop(get_items_repository, None)


@pytest.mark.parametrize(
    ("is_verified_seller", "images_qty", "expected"),
    [
        (True, 0, False),
        (True, 1, False),
        (False, 0, True),
        (False, 1, False),
    ],
)
def test_simple_predict_returns_boolean(
    client, items_repository, payload, is_verified_seller, images_qty, expected
):
    payload.update(
        is_verified_seller=is_verified_seller,
        images_qty=images_qty,
    )
    items_repository.get_for_prediction.return_value = PredictionRequest(**payload)

    response = client.post("/simple_predict", json={"item_id": 10})

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert type(response.json()) is bool
    assert response.json() is expected
    items_repository.get_for_prediction.assert_awaited_once_with(10)


@pytest.mark.parametrize("item_id", [1, 2147483647])
def test_simple_predict_accepts_identifier_bounds(
    client, items_repository, payload, item_id
):
    payload["item_id"] = item_id
    items_repository.get_for_prediction.return_value = PredictionRequest(**payload)

    response = client.post("/simple_predict", json={"item_id": item_id})

    assert response.status_code == 200
    items_repository.get_for_prediction.assert_awaited_once_with(item_id)


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"item_id": None},
        {"item_id": True},
        {"item_id": False},
        {"item_id": 0},
        {"item_id": -1},
        {"item_id": 2147483648},
        {"item_id": 10.0},
        {"item_id": "10"},
        {"item_id": []},
        {"item_id": {}},
        {"item_id": 10, "unexpected": "value"},
    ],
)
def test_simple_predict_rejects_invalid_fields(client, items_repository, body):
    response = client.post("/simple_predict", json=body)

    assert response.status_code == 400
    assert isinstance(response.json()["detail"], list)
    items_repository.get_for_prediction.assert_not_awaited()


@pytest.mark.parametrize("body", ["", "{", "null", "[]", "123", '"text"'])
def test_simple_predict_rejects_invalid_body(client, items_repository, body):
    response = client.post(
        "/simple_predict", content=body, headers={"Content-Type": "application/json"}
    )

    assert response.status_code == 400
    assert isinstance(response.json()["detail"], list)
    items_repository.get_for_prediction.assert_not_awaited()


def test_simple_predict_missing_item_returns_not_found(client, items_repository):
    items_repository.get_for_prediction.return_value = None

    response = client.post("/simple_predict", json={"item_id": 10})

    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}
    items_repository.get_for_prediction.assert_awaited_once_with(10)


def test_simple_predict_repository_error_returns_internal_server_error(
    client, items_repository
):
    items_repository.get_for_prediction.side_effect = RuntimeError(
        "private storage failure details"
    )

    response = client.post("/simple_predict", json={"item_id": 10})

    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}
    assert "private storage failure details" not in response.text
    items_repository.get_for_prediction.assert_awaited_once_with(10)


def test_simple_predict_business_error_returns_internal_server_error(
    client, items_repository, monkeypatch
):
    def fail_prediction(self, item):
        raise RuntimeError("private business failure details")

    monkeypatch.setattr(ModerationService, "predict", fail_prediction)

    response = client.post("/simple_predict", json={"item_id": 10})

    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}
    assert "private business failure details" not in response.text
    items_repository.get_for_prediction.assert_awaited_once_with(10)


def test_audit(client, items_repository, audit_path):
    response = client.post("/simple_predict", json={"item_id": 10})
    record = json.loads(audit_path.read_text())
    assert record["endpoint"] == "/simple_predict"
    assert record["item_id"] == 10
    assert record["is_violation"] == response.json()
    assert record["time"]


def test_audit_error(client, items_repository, audit_path):
    audit_path.mkdir()
    assert client.post("/simple_predict", json={"item_id": 10}).status_code == 200
