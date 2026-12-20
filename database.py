import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import Request

import metrics


def database_url() -> str:
    return os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw")


async def direct_connection() -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(
        database_url(),
        timeout=5,
        command_timeout=5,
    )
    try:
        yield connection
    finally:
        await connection.close()


connect = asynccontextmanager(direct_connection)


@asynccontextmanager
async def checkout(pool):
    with metrics.db_wait.time():
        connection = await pool.acquire(timeout=0.25)
    try:
        with metrics.db_busy.track_inprogress():
            yield connection
    finally:
        await pool.release(connection)


async def get_connection(request: Request):
    async with checkout(request.app.state.pool) as connection:
        yield connection
