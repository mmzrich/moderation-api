import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg


def database_url() -> str:
    return os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw")


async def get_connection() -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(
        database_url(),
        timeout=5,
        command_timeout=5,
    )
    try:
        yield connection
    finally:
        await connection.close()


connect = asynccontextmanager(get_connection)
