import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import asyncpg
import pytest
from aiokafka import TopicPartition
from prometheus_client import REGISTRY

from jobs import moderation_worker as worker
from jobs.outbox_relay import publish_one
from repositories.tasks import TOPIC, enqueue

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


@pytest.fixture
async def item_id(users_repository, items_repository):
    seller = await users_repository.create(first_name="Иван", last_name="Петров")
    return await items_repository.create(
        seller_id=seller, name="Стол", description="Новый", category=1
    )


@pytest.fixture
async def message(api_client, connection, item_id):
    response = await api_client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 200
    task_id = response.json()["task_id"]
    assert response.json() == {"task_id": task_id, "status": "pending"}
    row = await connection.fetchrow(
        "SELECT * FROM outbox WHERE payload->>'task_id' = $1", str(task_id)
    )
    event = worker.Event.model_validate_json(row["payload"])
    assert event.event_id == row["event_id"]
    assert event.task_id == task_id
    assert event.item_id == item_id
    assert row["key"] == str(item_id)
    assert row["topic"] == TOPIC
    assert row["published_at"] is None
    assert row["trace_id"] == response.headers["X-Request-ID"]
    return SimpleNamespace(
        headers=[("trace_id", row["trace_id"].encode())],
        topic=TOPIC,
        partition=1,
        offset=9,
        key=row["key"].encode(),
        value=row["payload"].encode(),
        task_id=task_id,
    )


@pytest.fixture
def acquire(connection):
    @asynccontextmanager
    async def get_connection():
        yield connection

    return get_connection


@pytest.fixture
def consumer(message):
    mock = MagicMock()
    mock.stopping = asyncio.Event()
    mock.getmany = AsyncMock(return_value={TopicPartition(TOPIC, 1): [message]})
    mock.commit = AsyncMock(side_effect=lambda offsets: mock.stopping.set())
    return mock


@pytest.fixture
def sleep():
    with patch("jobs.moderation_worker.asyncio.sleep", new_callable=AsyncMock) as mock:
        yield mock


async def test_pending(api_client, message):
    response = await api_client.get(f"/moderation_result/{message.task_id}")
    assert response.json() == {
        "task_id": message.task_id,
        "status": "pending",
        "is_violation": None,
        "error_message": None,
    }


async def test_missing(api_client, connection, item_id):
    task = await enqueue(connection, item_id)
    await connection.execute("DELETE FROM moderation_results WHERE id = $1", task)
    await connection.execute("DELETE FROM items WHERE id = $1", item_id)
    assert (await api_client.get(f"/moderation_result/{task}")).status_code == 404
    response = await api_client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 404


@pytest.mark.parametrize("value", [0, -1, 2147483648, "bad"])
async def test_validation(api_client, value):
    response = await api_client.post("/async_predict", json={"item_id": value})
    assert response.status_code == 400
    assert (await api_client.get(f"/moderation_result/{value}")).status_code == 400


async def test_outbox_rollback(connection, item_id):
    await connection.execute(
        "CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING DEFAULTS, CHECK (false)) ON COMMIT DROP"
    )
    with pytest.raises(asyncpg.CheckViolationError):
        await enqueue(connection, item_id)
    assert not await connection.fetchval(
        "SELECT 1 FROM moderation_results WHERE item_id = $1", item_id
    )


async def test_relay(connection, item_id):
    await connection.execute(
        "CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING DEFAULTS)"
    )
    await enqueue(connection, item_id)
    producer = AsyncMock()
    producer.send_and_wait.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await publish_one(connection, producer)
    producer.reset_mock(side_effect=True)
    assert await publish_one(connection, producer)
    assert not await publish_one(connection, producer)
    row = await connection.fetchrow("SELECT * FROM outbox")
    assert row["published_at"]
    producer.send_and_wait.assert_awaited_once_with(
        TOPIC,
        row["payload"].encode(),
        key=str(item_id).encode(),
        headers=[("trace_id", row["trace_id"].encode())],
    )


@pytest.mark.parametrize("failures", [0, 2])
async def test_success_and_duplicate(
    acquire, api_client, message, consumer, sleep, failures
):
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dlq = REGISTRY.get_sample_value("moderation_dlq_total")
    producer = AsyncMock()
    errors = [TimeoutError("timeout")] * failures
    with patch.object(
        worker.ModerationService, "predict", side_effect=[*errors, True]
    ) as predict:
        await worker.consume(acquire, producer, consumer, consumer.stopping)
        await worker.handle_with_retry(acquire, producer, message)
    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == failures
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dlq == 0
    assert predict.call_count == failures + 1
    assert sleep.await_count == failures
    producer.send_and_wait.assert_not_awaited()
    consumer.commit.assert_awaited_once_with({TopicPartition(TOPIC, 1): 10})
    response = await api_client.get(f"/moderation_result/{message.task_id}")
    assert response.json() == {
        "task_id": message.task_id,
        "status": "completed",
        "is_violation": True,
        "error_message": None,
    }


@pytest.mark.parametrize(
    "reason, attempts", [("deleted", 1), ("invalid", 1), ("timeout", 3)]
)
async def test_failure(
    acquire, api_client, connection, item_id, message, consumer, sleep, reason, attempts
):
    if reason == "deleted":
        await connection.execute("DELETE FROM items WHERE id = $1", item_id)
    if reason == "invalid":
        message.value = json.dumps({"task_id": message.task_id}).encode()
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dlq = REGISTRY.get_sample_value("moderation_dlq_total")
    producer = AsyncMock()
    with patch.object(
        worker.ModerationService, "predict", side_effect=TimeoutError("timeout")
    ):
        await worker.consume(acquire, producer, consumer, consumer.stopping)
    assert (
        REGISTRY.get_sample_value("moderation_retries_total") - retries == attempts - 1
    )
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dlq == 1
    assert sleep.await_count == attempts - 1
    producer.send_and_wait.assert_awaited_once()
    args, kwargs = producer.send_and_wait.await_args
    assert args[0] == TOPIC + ".dlq"
    assert kwargs["key"] == message.key
    assert kwargs["headers"] == message.headers
    report = json.loads(args[1])
    assert report["original"] == json.loads(message.value)
    assert report["attempts"] == attempts
    assert report["error_type"] == (
        "TemporaryModerationError" if attempts == 3 else "PermanentModerationError"
    )
    assert (report["topic"], report["partition"], report["offset"]) == (TOPIC, 1, 9)
    consumer.commit.assert_awaited_once()
    response = await api_client.get(f"/moderation_result/{message.task_id}")
    assert response.json() == {
        "task_id": message.task_id,
        "status": "failed",
        "is_violation": None,
        "error_message": report["error_message"],
    }


async def test_dlq_unavailable(acquire, consumer, message, connection, item_id):
    await connection.execute("DELETE FROM items WHERE id = $1", item_id)
    producer = AsyncMock()
    producer.send_and_wait.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await worker.consume(acquire, producer, consumer, consumer.stopping)
    consumer.commit.assert_not_awaited()
    assert (
        await connection.fetchval(
            "SELECT status FROM moderation_results WHERE id = $1", message.task_id
        )
        == "pending"
    )


async def test_monitor_alert(connection, acquire, monkeypatch):
    from jobs import moderation_monitor

    monkeypatch.setattr(moderation_monitor, "connect", acquire)
    await connection.execute("""
        CREATE TEMP TABLE moderation_results (LIKE public.moderation_results INCLUDING ALL);
        CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING ALL);
        INSERT INTO moderation_results (created_at) VALUES (now() - interval '11 minutes');
        INSERT INTO moderation_results (status, processed_at)
        VALUES ('failed', now()), ('failed', now() - interval '2 hours');
        INSERT INTO outbox (event_id, topic, key, payload, created_at)
        VALUES (gen_random_uuid(), 'topic', 'key', '{}', now() - interval '3 minutes')
    """)
    assert await moderation_monitor.metrics() == {
        "pending": 1,
        "oldest_pending_seconds": 660,
        "unpublished": 1,
        "oldest_unpublished_seconds": 180,
        "failed_last_hour": 1,
        "alert": True,
    }


async def test_stop_during_prediction(acquire, consumer, message, api_client):
    def predict(item):
        consumer.stopping.set()
        return True

    consumer.commit = AsyncMock()
    with patch.object(worker.ModerationService, "predict", side_effect=predict):
        await worker.consume(acquire, AsyncMock(), consumer, consumer.stopping)
    consumer.getmany.assert_awaited_once()
    consumer.commit.assert_awaited_once_with({TopicPartition(TOPIC, 1): 10})
    response = await api_client.get(f"/moderation_result/{message.task_id}")
    assert response.json()["status"] == "completed"


async def test_close_rejects_cached_item(api_client, item_id, redis_client):
    body = {"item_id": item_id}
    redis_client.get.return_value = b"1"
    assert (await api_client.post("/simple_predict", json=body)).status_code == 200
    assert (await api_client.post("/close", json=body)).status_code == 200
    for path in ("/simple_predict", "/async_predict"):
        assert (await api_client.post(path, json=body)).status_code == 404
    redis_client.get.assert_awaited_once()


async def test_relay_metrics(connection, item_id):
    from jobs import outbox_relay as relay

    await connection.execute(
        "CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING ALL)"
    )
    await enqueue(connection, item_id)
    await connection.execute(
        "UPDATE outbox SET created_at = now() - interval '1 minute'"
    )
    await relay.update_metrics(connection)
    before = REGISTRY.get_sample_value("outbox_unpublished")
    age = REGISTRY.get_sample_value("outbox_oldest_unpublished_age_seconds")
    await relay.publish_one(connection, AsyncMock())
    await relay.update_metrics(connection)
    assert before - REGISTRY.get_sample_value("outbox_unpublished") == 1
    assert (
        age - REGISTRY.get_sample_value("outbox_oldest_unpublished_age_seconds") == 60
    )


async def test_trace_chain(connection, api_client, item_id, consumer, acquire):
    from tracing import trace_id

    await connection.execute(
        "CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING ALL)"
    )
    response = await api_client.post(
        "/async_predict",
        json={"item_id": item_id},
        headers={"X-Request-ID": "trace-42"},
    )
    assert response.headers["X-Request-ID"] == "trace-42"
    assert await connection.fetchval("SELECT trace_id FROM outbox") == "trace-42"
    producer = AsyncMock()
    await publish_one(connection, producer)
    args, kwargs = producer.send_and_wait.await_args
    assert kwargs["headers"] == [("trace_id", b"trace-42")]
    message = SimpleNamespace(
        topic=args[0], value=args[1], partition=1, offset=0, **kwargs
    )
    consumer.getmany.return_value = {TopicPartition(TOPIC, 1): [message]}
    seen = []
    with patch.object(
        worker.ModerationService,
        "predict",
        side_effect=lambda item: seen.append(trace_id.get()) or True,
    ):
        await worker.consume(acquire, producer, consumer, consumer.stopping)
    assert seen == ["trace-42"]
    assert trace_id.get() is None
