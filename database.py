import os
from collections.abc import AsyncIterator

import asyncpg


async def get_connection() -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(
        os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw"),
        timeout=5,
        command_timeout=5,
    )
    try:
        yield connection
    finally:
        await connection.close()
