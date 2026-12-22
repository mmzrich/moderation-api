import pytest
from fastapi.testclient import TestClient

from main import app
from repositories.cache import CacheLookup
from routers.predict import get_cached_service
from services.cached_predictions import CachedPredictionService
from services.model import Model


class UnavailableCache:
    async def lookup(self, item_id):
        return CacheLookup()

    async def invalidate(self, item_id):
        pass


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
def client():
    app.dependency_overrides[get_cached_service] = lambda: CachedPredictionService(
        UnavailableCache(), app.state.model
    )
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client
    app.dependency_overrides.clear()
