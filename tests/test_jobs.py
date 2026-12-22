from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest

from jobs import cleanup, monitor_queue

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def pool():
    @asynccontextmanager
    async def transaction():
        yield

    @asynccontextmanager
    async def acquire(**kwargs):
        yield Mock(transaction=transaction)

    return Mock(acquire=acquire)


@pytest.mark.parametrize("locked", [False, True])
async def test_cleanup_deletes_expired_entries_only_after_lock(monkeypatch, pool, locked):
    repo = AsyncMock()
    repo.try_cleanup_lock.return_value = locked
    repo.cleanup.return_value = (2, 1)
    monkeypatch.setattr(cleanup, "TasksRepository", lambda connection: repo)

    result = await cleanup.cleanup(pool, 7)

    if locked:
        assert result == (2, 1)
        repo.cleanup.assert_awaited_once_with(7)
    else:
        assert result is None
        repo.cleanup.assert_not_awaited()


async def test_monitor_reports_stuck_and_unpublished_jobs(monkeypatch, pool):
    tasks_repo = Mock(queue_stats=AsyncMock(return_value={"pending": 4, "stuck": 2}))
    outbox = Mock(stats=AsyncMock(return_value={"pending": 3, "oldest_age_seconds": 18}))
    monkeypatch.setattr(monitor_queue, "TasksRepository", lambda connection: tasks_repo)
    monkeypatch.setattr(monitor_queue, "OutboxRepository", lambda connection: outbox)

    stats = await monitor_queue.collect_queue_stats(pool, 30)

    tasks_repo.queue_stats.assert_awaited_once_with(30)
    assert stats == {
        "pending": 4,
        "stuck": 2,
        "unpublished": 3,
        "oldest_outbox_age_seconds": 18,
    }
