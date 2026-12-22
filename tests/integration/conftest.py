import os

import asyncpg
import pytest
from httpx import ASGITransport, AsyncClient

from main import app
from repositories.cache import CacheLookup
from repositories.items import ItemsRepository
from repositories.users import UsersRepository
from routers.predict import get_cached_service, get_items_repository
from services.cached_predictions import CachedPredictionService


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def connection():
    database_url = os.getenv("TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("Set TEST_DATABASE_URL to run PostgreSQL integration tests")

    connection = await asyncpg.connect(database_url, timeout=5, command_timeout=5)
    try:
        transaction = connection.transaction()
        await transaction.start()
        try:
            yield connection
        finally:
            await transaction.rollback()
    finally:
        await connection.close()


@pytest.fixture
def users_repository(connection):
    return UsersRepository(connection)


@pytest.fixture
def items_repository(connection):
    return ItemsRepository(connection)


@pytest.fixture
async def api_client(connection):
    class EmptyCache:
        async def lookup(self, item_id):
            return CacheLookup()

        async def invalidate(self, item_id):
            pass

    previous_overrides = app.dependency_overrides.copy()
    app.dependency_overrides[get_items_repository] = lambda: ItemsRepository(connection)
    app.dependency_overrides[get_cached_service] = lambda: CachedPredictionService(
        EmptyCache(), app.state.model
    )
    try:
        async with app.router.lifespan_context(app), AsyncClient(
            transport=ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            yield client
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(previous_overrides)
