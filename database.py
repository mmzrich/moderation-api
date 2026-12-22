import asyncpg
from fastapi import Request

from settings import settings


def create_pool() -> asyncpg.Pool:
    return asyncpg.create_pool(
        settings.database_url,
        min_size=0,
        max_size=settings.db_pool_size,
        timeout=settings.db_timeout,
        command_timeout=settings.db_timeout,
    )


def get_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.pool
