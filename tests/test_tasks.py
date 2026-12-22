from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from services import tasks

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def task_repo(monkeypatch):
    history = []
    repo = AsyncMock()
    repo.lock_open_item.return_value = True

    @asynccontextmanager
    async def transaction():
        history.append("begin")
        try:
            yield
        except Exception:
            history.append("rollback")
            raise
        else:
            history.append("commit")

    @asynccontextmanager
    async def acquire(**kwargs):
        yield Mock(transaction=transaction)

    monkeypatch.setattr(tasks, "TasksRepository", lambda connection: repo)
    return Mock(acquire=acquire), repo, history


async def test_submit_commits_task_and_event_together(task_repo):
    pool, repo, history = task_repo

    task_id = await tasks.submit(pool, 12, "trace-test")

    repo.create.assert_awaited_once_with(task_id, 12)
    repo.enqueue.assert_awaited_once_with(task_id, 12, "trace-test")
    assert history == ["begin", "commit"]


async def test_submit_rolls_back_if_enqueue_fails(task_repo):
    pool, repo, history = task_repo
    repo.enqueue.side_effect = RuntimeError("outbox failure")

    with pytest.raises(RuntimeError, match="outbox failure"):
        await tasks.submit(pool, 12, "trace-test")

    assert history == ["begin", "rollback"]


async def test_submit_rejects_missing_or_closed_item(task_repo):
    pool, repo, history = task_repo
    repo.lock_open_item.return_value = False

    with pytest.raises(tasks.ItemNotFound):
        await tasks.submit(pool, 12, "trace-test")

    repo.create.assert_not_awaited()
    repo.enqueue.assert_not_awaited()


async def test_audit_failure_does_not_break_http_response(task_repo):
    pool, repo, history = task_repo
    repo.audit.side_effect = OSError("connection lost")
    task_id = uuid4()

    await tasks.audit_result(pool, task_id, "trace-test")

    repo.audit.assert_awaited_once_with(task_id, "trace-test", submitted=False)
