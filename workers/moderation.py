import asyncio
import json
import logging
import random
from dataclasses import dataclass
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import CommitFailedError, IllegalStateError
from aiokafka.structs import ConsumerRecord, TopicPartition
from prometheus_client import Counter, Histogram

from clients.kafka import create_consumer, create_producer, publish
from database import create_pool
from observability.logging import configure_logging, trace_id
from repositories.items import ItemsRepository
from repositories.tasks import TasksRepository
from schemas.prediction import PredictionRequest
from services.model import Model, ModelUnavailable
from settings import settings
from workers.runtime import shutdown_event, start_metrics

logger = logging.getLogger(__name__)
EVENTS = Counter("moderation_worker_events_total", "Moderation events", ["outcome"])
RETRIES = Counter("moderation_worker_retries_total", "Moderation processing retries")
DURATION = Histogram(
    "moderation_worker_duration_seconds", "Time to process a moderation event"
)
MAX_ATTEMPTS = 4
RETRYABLE_ERRORS = (
    ModelUnavailable,
    OSError,
    TimeoutError,
    asyncpg.PostgresConnectionError,
    asyncpg.InterfaceError,
    asyncpg.SerializationError,
    asyncpg.DeadlockDetectedError,
)


@dataclass(frozen=True)
class ModerationEvent:
    event_id: UUID
    task_id: UUID
    item_id: int

    @classmethod
    def parse(cls, value: bytes) -> "ModerationEvent":
        data = json.loads(value)
        if not isinstance(data, dict):
            raise ValueError("Expected an object")
        item_id = data["item_id"]
        if type(item_id) is not int or not 1 <= item_id <= 2_147_483_647:
            raise ValueError("Invalid item ID")
        return cls(UUID(data["event_id"]), UUID(data["task_id"]), item_id)


async def load_item(
    pool: asyncpg.Pool, event: ModerationEvent
) -> tuple[PredictionRequest | None, str]:
    async with pool.acquire(timeout=settings.db_timeout) as connection:
        status = await TasksRepository(connection).status(event.task_id, event.item_id)
        if status is None:
            return None, "discarded"
        if status != "pending":
            return None, "duplicate"
        item = await ItemsRepository(connection).get_for_prediction(event.item_id)
        return item, "pending" if item is not None else "discarded"


async def finish_event(
    pool: asyncpg.Pool,
    event: ModerationEvent,
    *,
    result: bool | None = None,
    failure: str | None = None,
) -> str:
    async with pool.acquire(timeout=settings.db_timeout) as connection:
        async with connection.transaction():
            repository = TasksRepository(connection)
            if not await repository.lock_open_item(event.item_id):
                return "discarded"
            status = await repository.status(event.task_id, event.item_id, lock=True)
            if status is None:
                return "discarded"
            if status != "pending" or not await repository.record_processed(
                event.event_id, event.task_id
            ):
                return "duplicate"
            await repository.finish(
                event.task_id, result, "Moderation failed" if failure is not None else None
            )
            if failure is not None:
                await repository.enqueue(
                    event.task_id,
                    event.item_id,
                    trace_id.get(),
                    failure=failure,
                    original_event_id=event.event_id,
                )
                return "failed"
            return "completed"


async def process_event(pool: asyncpg.Pool, model: Model, event: ModerationEvent) -> str:
    fields = {"task_id": str(event.task_id), "event_id": str(event.event_id)}
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            item, status = await load_item(pool, event)
            if item is None:
                return status
            result = await model.predict(item)
            return await finish_event(pool, event, result=result)
        except Exception as exc:
            if attempt == MAX_ATTEMPTS or not isinstance(exc, RETRYABLE_ERRORS):
                logger.exception("Moderation failed", extra=fields)
                return await finish_event(pool, event, failure=type(exc).__name__)
            RETRIES.inc()
            delay = 0.25 * 2 ** (attempt - 1)
            logger.warning("Retrying moderation attempt=%d", attempt + 1, extra=fields)
            await asyncio.sleep(random.uniform(delay / 2, delay))
    raise AssertionError("Expected at least one processing attempt")


async def handle_record(
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
    pool: asyncpg.Pool,
    model: Model,
    record: ConsumerRecord,
) -> None:
    context = dict(record.headers).get("trace_id", b"-") or b"-"
    token = trace_id.set(context.decode(errors="replace"))
    fields = {"partition": record.partition, "offset": record.offset}
    try:
        with DURATION.time():
            try:
                event = ModerationEvent.parse(record.value)
            except (TypeError, ValueError, KeyError, AttributeError):
                key = f"{record.topic}:{record.partition}:{record.offset}"
                payload = json.dumps(
                    {
                        "reason": "invalid_event",
                        "source": key,
                        "payload": (record.value or b"")[:4096].decode(errors="replace"),
                    }
                )
                await publish(producer, settings.kafka_dlq_topic, payload, key, trace_id.get())
                outcome = "invalid"
            else:
                fields.update(task_id=str(event.task_id), event_id=str(event.event_id))
                outcome = await process_event(pool, model, event)
        partition = TopicPartition(record.topic, record.partition)
        try:
            await consumer.commit({partition: record.offset + 1})
        except (CommitFailedError, IllegalStateError):
            logger.warning("Partition reassigned before offset commit", extra=fields)
        EVENTS.labels(outcome).inc()
        logger.info("Moderation handled outcome=%s", outcome, extra=fields)
    except Exception:
        logger.exception("Moderation message left uncommitted", extra=fields)
        raise
    finally:
        trace_id.reset(token)


async def run(
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
    pool: asyncpg.Pool,
    model: Model,
    stop: asyncio.Event,
) -> None:
    while not stop.is_set():
        batches = await consumer.getmany(timeout_ms=1000, max_records=1)
        for records in batches.values():
            for record in records:
                if stop.is_set():
                    return
                await handle_record(consumer, producer, pool, model, record)


async def main() -> None:
    configure_logging("worker")
    stop = shutdown_event()
    start_metrics(8002)
    async with create_pool() as pool, create_producer() as producer:
        async with create_consumer() as consumer:
            await run(consumer, producer, pool, Model(), stop)


if __name__ == "__main__":
    asyncio.run(main())
