import os

import asyncpg
import pytest
from httpx import ASGITransport, AsyncClient

import database
from main import app
from repositories.items import ItemsRepository
from repositories.users import UsersRepository
from routers.predict import get_items_repository, get_slots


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
    async def get_connection():
        return connection

    previous_overrides = app.dependency_overrides.copy()
    app.dependency_overrides[database.get_connection] = get_connection
    app.dependency_overrides[get_items_repository] = lambda: ItemsRepository(connection)
    app.dependency_overrides[get_slots] = lambda: None
    try:
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            yield client
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(previous_overrides)
