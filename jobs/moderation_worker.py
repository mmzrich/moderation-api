import asyncio
import json
import logging
import os
import random
import signal
from datetime import UTC, datetime
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import Counter, Histogram, start_http_server
from pydantic import AwareDatetime, BaseModel, Field, ValidationError

from database import database_url
from jobs.kafka import BROKERS, running
from repositories.items import ItemsRepository
from repositories.predictions import InMemoryPredictionRepository
from repositories.tasks import TOPIC
from services import model
from services.moderation import ModerationService
from tracing import configure_logging, trace, trace_id

logger = logging.getLogger(__name__)
MAX_ATTEMPTS = 3
messages_total = Counter("moderation_messages_total", "Message outcomes", ["status"])
retries = Counter("moderation_retries_total", "Repeated attempts")
dlq = Counter("moderation_dlq_total", "Messages published to DLQ")
e2e = Histogram(
    "moderation_task_e2e_seconds",
    "Time from enqueue to final state",
    buckets=(0.1, 0.25, 0.5, 1, 2, 3, 5, 10, 15, 30, 60, 120, 300, 600),
)
for status in ("completed", "duplicate", "failed"):
    messages_total.labels(status)


def duplicate(event):
    logger.info("Skipping duplicate %s", event.event_id)
    messages_total.labels("duplicate").inc()


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


class Event(BaseModel):
    event_id: UUID
    task_id: int = Field(strict=True, gt=0, le=2_147_483_647)
    item_id: int = Field(strict=True, gt=0, le=2_147_483_647)
    created_at: AwareDatetime


def backoff_delay(attempt: int) -> float:
    return min(0.5 * 2**attempt, 10) + random.uniform(0, 0.25)


async def claim(connection, event_id):
    return await connection.fetchval(
        """
        INSERT INTO processed_events (event_id) VALUES ($1)
        ON CONFLICT DO NOTHING RETURNING event_id
        """,
        event_id,
    )


async def moderate(acquire, event):
    try:
        async with acquire() as connection:
            if await connection.fetchval(
                "SELECT 1 FROM processed_events WHERE event_id = $1", event.event_id
            ):
                return duplicate(event)
            item = await ItemsRepository(connection).get_for_prediction(event.item_id)
        if item is None:
            raise PermanentModerationError("Item not found")
        service = ModerationService(InMemoryPredictionRepository())
        result = await model.predict(service, item)
        async with acquire() as connection, connection.transaction():
            if not await claim(connection, event.event_id):
                return duplicate(event)
            updated = await connection.fetchval(
                """
                UPDATE moderation_results
                SET status = 'completed', is_violation = $1, processed_at = clock_timestamp()
                WHERE id = $2 AND item_id = $3 AND status = 'pending'
                RETURNING extract(epoch FROM processed_at - created_at)::float8
                """,
                result,
                event.task_id,
                event.item_id,
            )
            if updated is None:
                raise PermanentModerationError("No matching pending task")
        logger.info("Completed task %s, event %s", event.task_id, event.event_id)
        messages_total.labels("completed").inc()
        e2e.observe(updated)
    except (
        model.ModelError,
        OSError,
        asyncpg.PostgresError,
        asyncpg.InterfaceError,
    ) as exc:
        raise TemporaryModerationError(str(exc) or type(exc).__name__) from exc


async def send_failure(acquire, producer, message, event, error, attempts):
    try:
        original = json.loads(message.value)
    except (ValueError, TypeError):
        original = (message.value or b"").decode(errors="replace")
    report = {
        "original": original,
        "error_type": type(error).__name__,
        "error_message": str(error),
        "attempts": attempts,
        "time": datetime.now(UTC).isoformat(),
        "topic": message.topic,
        "partition": message.partition,
        "offset": message.offset,
    }
    async with acquire() as connection, connection.transaction():
        if event and not await claim(connection, event.event_id):
            return duplicate(event)
        elapsed = None
        if isinstance(original, dict):
            task_id = original.get("task_id")
            if type(task_id) is int and 0 < task_id <= 2_147_483_647:
                elapsed = await connection.fetchval(
                    """
                    UPDATE moderation_results
                    SET status = 'failed', error_message = $1, processed_at = clock_timestamp()
                    WHERE id = $2 AND status = 'pending'
                    RETURNING extract(epoch FROM processed_at - created_at)::float8
                    """,
                    str(error),
                    task_id,
                )
        await producer.send_and_wait(
            TOPIC + ".dlq",
            json.dumps(report).encode(),
            key=message.key,
            headers=[("trace_id", trace_id.get().encode())] if trace_id.get() else [],
        )
        logger.warning("Sent offset %s to DLQ: %s", message.offset, error)
        dlq.inc()
    messages_total.labels("failed").inc()
    if elapsed is not None:
        e2e.observe(elapsed)


async def handle_with_retry(acquire, producer, message):
    try:
        event = Event.model_validate_json(message.value or b"")
    except ValidationError as exc:
        await send_failure(
            acquire, producer, message, None, PermanentModerationError(str(exc)), 1
        )
        return

    for attempt in range(MAX_ATTEMPTS):
        try:
            await moderate(acquire, event)
            return
        except TemporaryModerationError as exc:
            if attempt + 1 == MAX_ATTEMPTS:
                await send_failure(acquire, producer, message, event, exc, attempt + 1)
                return
            await asyncio.sleep(backoff_delay(attempt))
            retries.inc()
        except PermanentModerationError as exc:
            await send_failure(acquire, producer, message, event, exc, attempt + 1)
            return


async def consume(acquire, producer, consumer, stopping):
    while not stopping.is_set():
        batch = await consumer.getmany(timeout_ms=500, max_records=1)
        for partition, messages in batch.items():
            for message in messages:
                if stopping.is_set():
                    return
                headers = dict(message.headers or ())
                request_id = (headers.get("trace_id") or b"").decode(errors="replace")
                with trace(request_id):
                    await handle_with_retry(acquire, producer, message)
                    await consumer.commit({partition: message.offset + 1})


async def main():
    start_http_server(int(os.getenv("WORKER_METRICS_PORT", "8001")))
    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stopping.set)

    while not stopping.is_set():
        try:
            async with (
                asyncpg.create_pool(
                    database_url(), min_size=1, max_size=1, timeout=5, command_timeout=5
                ) as pool,
                running(
                    AIOKafkaProducer(bootstrap_servers=BROKERS, acks="all")
                ) as producer,
                running(
                    AIOKafkaConsumer(
                        TOPIC,
                        bootstrap_servers=BROKERS,
                        group_id="moderation-worker",
                        enable_auto_commit=False,
                        auto_offset_reset="earliest",
                    )
                ) as consumer,
            ):
                await consume(
                    lambda: pool.acquire(timeout=0.5), producer, consumer, stopping
                )
        except Exception:
            logger.exception("Worker stopped, restarting from committed offsets")
            try:
                await asyncio.wait_for(stopping.wait(), timeout=2)
            except TimeoutError:
                continue


if __name__ == "__main__":
    configure_logging("worker")
    asyncio.run(main())
