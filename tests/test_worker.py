import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from aiokafka.errors import CommitFailedError
from aiokafka.structs import TopicPartition

from observability.logging import trace_id
from services.model import ModelUnavailable
from workers import moderation, relay

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def event():
    return moderation.ModerationEvent(uuid4(), uuid4(), 14)


@pytest.fixture
def record(event):
    return SimpleNamespace(
        topic="moderation.requests",
        partition=2,
        offset=8,
        headers=[("trace_id", b"trace-test")],
        value=json.dumps(
            {
                "event_id": str(event.event_id),
                "task_id": str(event.task_id),
                "item_id": event.item_id,
            }
        ).encode(),
    )


@pytest.mark.parametrize("permanent", [False, True])
async def test_worker_retries_transient_errors_then_queues_dlq(monkeypatch, event, permanent):
    pool = object()
    error = ValueError("invalid input") if permanent else ModelUnavailable("busy")
    model = Mock(predict=AsyncMock(side_effect=error))
    load = AsyncMock(return_value=(object(), "pending"))
    finish = AsyncMock(return_value="failed")
    sleep = AsyncMock()
    monkeypatch.setattr(moderation, "load_item", load)
    monkeypatch.setattr(moderation, "finish_event", finish)
    monkeypatch.setattr(moderation.asyncio, "sleep", sleep)

    assert await moderation.process_event(pool, model, event) == "failed"

    attempts = 1 if permanent else moderation.MAX_ATTEMPTS
    assert model.predict.await_count == attempts
    assert sleep.await_count == attempts - 1
    for attempt, call in enumerate(sleep.await_args_list):
        ceiling = 0.25 * 2 ** attempt
        assert ceiling / 2 <= call.args[0] <= ceiling
    finish.assert_awaited_once_with(pool, event, failure=type(error).__name__)


@pytest.mark.parametrize("outcome", ["duplicate", "discarded"])
async def test_worker_skips_inference_for_terminal_or_closed_job(monkeypatch, event, outcome):
    monkeypatch.setattr(moderation, "load_item", AsyncMock(return_value=(None, outcome)))
    model = Mock(predict=AsyncMock())

    assert await moderation.process_event(object(), model, event) == outcome

    model.predict.assert_not_awaited()


async def test_worker_commits_after_processing_with_propagated_trace(
    monkeypatch, record, event
):
    consumer = Mock(commit=AsyncMock())
    pool = object()
    model = object()

    async def process(received_pool, received_model, received_event):
        assert (received_pool, received_model, received_event) == (pool, model, event)
        assert trace_id.get() == "trace-test"
        consumer.commit.assert_not_awaited()
        return "completed"

    monkeypatch.setattr(moderation, "process_event", process)

    await moderation.handle_record(consumer, object(), pool, model, record)

    consumer.commit.assert_awaited_once_with({TopicPartition(record.topic, 2): 9})
    assert trace_id.get() == "-"


async def test_worker_leaves_offset_uncommitted_if_database_write_fails(monkeypatch, record):
    consumer = Mock(commit=AsyncMock())
    monkeypatch.setattr(
        moderation, "process_event", AsyncMock(side_effect=OSError("database unavailable"))
    )

    with pytest.raises(OSError, match="database unavailable"):
        await moderation.handle_record(consumer, object(), object(), object(), record)

    consumer.commit.assert_not_awaited()


async def test_worker_can_continue_after_partition_reassignment(monkeypatch, record):
    consumer = Mock(commit=AsyncMock(side_effect=CommitFailedError))
    process = AsyncMock(return_value="completed")
    monkeypatch.setattr(moderation, "process_event", process)

    await moderation.handle_record(consumer, object(), object(), object(), record)

    process.assert_awaited_once()
    consumer.commit.assert_awaited_once()


async def test_worker_sends_invalid_messages_to_dlq_before_commit(monkeypatch, record):
    record.value = b"{"
    consumer = Mock(commit=AsyncMock())
    producer = object()

    async def publish(received_producer, topic, payload, key, trace):
        assert received_producer is producer
        assert topic == moderation.settings.kafka_dlq_topic
        assert json.loads(payload)["reason"] == "invalid_event"
        assert key == "moderation.requests:2:8"
        assert trace == "trace-test"
        consumer.commit.assert_not_awaited()

    monkeypatch.setattr(moderation, "publish", publish)

    await moderation.handle_record(consumer, producer, object(), object(), record)

    consumer.commit.assert_awaited_once()


async def test_worker_finishes_current_message_after_shutdown_signal(monkeypatch, record):
    stop = asyncio.Event()
    consumer = Mock(
        commit=AsyncMock(),
        getmany=AsyncMock(return_value={TopicPartition(record.topic, 2): [record]}),
    )

    async def process(pool, model, event):
        stop.set()
        return "completed"

    monkeypatch.setattr(moderation, "process_event", process)

    await moderation.run(consumer, object(), object(), object(), stop)

    consumer.getmany.assert_awaited_once()
    consumer.commit.assert_awaited_once()


@pytest.mark.parametrize("fails", [False, True])
async def test_relay_marks_published_after_broker_ack(monkeypatch, event, fails):
    repo = AsyncMock()
    repo.next_event.return_value = {
        "event_id": event.event_id,
        "task_id": event.task_id,
        "kind": "moderation_requested",
        "payload": "{}",
        "trace_id": "trace-test",
    }

    @asynccontextmanager
    async def transaction():
        yield

    @asynccontextmanager
    async def acquire(**kwargs):
        yield Mock(transaction=transaction)

    async def publish(producer, topic, payload, key, trace):
        assert trace_id.get() == trace == "trace-test"
        assert topic == relay.settings.kafka_topic
        repo.mark_published.assert_not_awaited()
        if fails:
            raise TimeoutError

    monkeypatch.setattr(relay, "OutboxRepository", lambda connection: repo)
    monkeypatch.setattr(relay, "publish", publish)
    pool = Mock(acquire=acquire)

    if fails:
        with pytest.raises(TimeoutError):
            await relay.relay_event(pool, object())
        repo.mark_published.assert_not_awaited()
    else:
        assert await relay.relay_event(pool, object())
        repo.mark_published.assert_awaited_once_with(event.event_id)
