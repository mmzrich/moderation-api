import json
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

from jobs.cleanup import cleanup
from observability.logging import trace_id
from services.tasks import audit_result, audit_submission, get_result, submit
from workers.moderation import ModerationEvent, finish_event

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


@pytest.fixture
def pool(connection):
    @asynccontextmanager
    async def acquire(**kwargs):
        yield connection

    return SimpleNamespace(acquire=acquire)


@pytest.fixture
async def item_id(users_repository, items_repository):
    seller = await users_repository.create(first_name="Иван", last_name="Петров")
    return await items_repository.create(
        seller_id=seller, name="Велосипед", description="Городской велосипед", category=1
    )


async def submit_event(pool, connection, item_id):
    task_id = await submit(pool, item_id, "trace-test")
    outbox = await connection.fetchrow(
        "SELECT event_id, payload, trace_id FROM outbox WHERE task_id = $1", task_id
    )
    assert outbox["trace_id"] == "trace-test"
    assert json.loads(outbox["payload"])["task_id"] == str(task_id)
    return ModerationEvent(outbox["event_id"], task_id, item_id)


async def test_complete_task_idempotently_and_audit(pool, connection, item_id):
    event = await submit_event(pool, connection, item_id)
    assert (await get_result(pool, event.task_id))["status"] == "pending"
    await audit_submission(pool, event.task_id, "trace-test")

    assert await finish_event(pool, event, result=True) == "completed"
    assert await finish_event(pool, event, result=False) == "duplicate"
    result = await get_result(pool, event.task_id)
    assert result["status"] == "completed"
    assert result["has_violations"] is True
    await audit_result(pool, event.task_id, "trace-result")
    await audit_result(pool, event.task_id, "trace-repeated")

    rows = await connection.fetch(
        """
        SELECT action, has_violations, trace_id
        FROM moderation_audit WHERE task_id = $1 ORDER BY action
        """,
        event.task_id,
    )
    assert [tuple(row) for row in rows] == [
        ("completed", True, "trace-result"),
        ("submitted", None, "trace-test"),
    ]


async def test_failed_task_saves_dlq_event_and_processed_marker(pool, connection, item_id):
    event = await submit_event(pool, connection, item_id)
    token = trace_id.set("trace-test")
    try:
        assert await finish_event(pool, event, failure="ModelUnavailable") == "failed"
    finally:
        trace_id.reset(token)

    result = await get_result(pool, event.task_id)
    assert result["status"] == "failed"
    assert result["error"] == "Moderation failed"
    row = await connection.fetchrow(
        """
        SELECT payload, trace_id FROM outbox
        WHERE task_id = $1 AND kind = 'moderation_failed'
        """,
        event.task_id,
    )
    assert row["trace_id"] == "trace-test"
    payload = json.loads(row["payload"])
    assert payload["error"] == "ModelUnavailable"
    assert payload["original_event_id"] == str(event.event_id)
    assert await connection.fetchval(
        "SELECT task_id FROM processed_events WHERE event_id = $1", event.event_id
    ) == event.task_id


async def test_close_cancels_pending_job_and_discards_redelivery(
    pool, connection, item_id, items_repository
):
    event = await submit_event(pool, connection, item_id)
    await audit_submission(pool, event.task_id, "trace-test")

    assert await items_repository.close(item_id)
    assert await finish_event(pool, event, result=True) == "discarded"

    assert await get_result(pool, event.task_id) is None
    assert not await connection.fetchval(
        "SELECT EXISTS(SELECT 1 FROM outbox WHERE task_id = $1)", event.task_id
    )
    assert not await connection.fetchval(
        "SELECT EXISTS(SELECT 1 FROM moderation_audit WHERE task_id = $1)", event.task_id
    )


async def test_cleanup_keeps_unpublished_events(pool, connection, item_id):
    published = await submit_event(pool, connection, item_id)
    pending = await submit_event(pool, connection, item_id)
    await finish_event(pool, published, result=True)
    await connection.execute(
        "UPDATE outbox SET published_at = now() - INTERVAL '8 days' WHERE event_id = $1",
        published.event_id,
    )
    await connection.execute(
        """
        UPDATE processed_events SET processed_at = now() - INTERVAL '8 days'
        WHERE event_id = $1
        """,
        published.event_id,
    )

    assert await cleanup(pool, 7) is not None

    assert await connection.fetchval(
        "SELECT event_id FROM outbox WHERE event_id = $1", published.event_id
    ) is None
    assert await connection.fetchval(
        "SELECT event_id FROM processed_events WHERE event_id = $1", published.event_id
    ) is None
    assert await connection.fetchval(
        "SELECT event_id FROM outbox WHERE event_id = $1", pending.event_id
    ) == pending.event_id
    assert await finish_event(pool, published, result=False) == "duplicate"
