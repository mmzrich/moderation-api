import asyncio
import logging
import os
import time

import asyncpg
from aiokafka import AIOKafkaProducer
from prometheus_client import Counter, Gauge, Histogram

from clients.kafka import create_producer, publish
from database import create_pool
from jobs.monitor_queue import collect_queue_stats
from observability.logging import configure_logging, trace_id
from repositories.tasks import OutboxRepository
from settings import settings
from workers.runtime import shutdown_event, start_metrics, wait_for_shutdown

logger = logging.getLogger(__name__)
PUBLICATIONS = Counter(
    "moderation_relay_publish_total", "Outbox publications", ["outcome"]
)
PUBLISH_DURATION = Histogram(
    "moderation_relay_publish_duration_seconds", "Outbox publish time in seconds"
)
OUTBOX_PENDING = Gauge("moderation_outbox_pending", "Unpublished outbox records")
OUTBOX_AGE = Gauge(
    "moderation_outbox_oldest_age_seconds", "Age of oldest unpublished outbox record"
)


async def relay_event(pool: asyncpg.Pool, producer: AIOKafkaProducer) -> bool:
    async with pool.acquire(timeout=settings.db_timeout) as connection:
        repository = OutboxRepository(connection)
        async with connection.transaction():
            event = await repository.next_event()
            if event is None:
                return False
            token = trace_id.set(event["trace_id"])
            fields = {
                "task_id": str(event["task_id"]),
                "event_id": str(event["event_id"]),
            }
            try:
                topic = (
                    settings.kafka_dlq_topic
                    if event["kind"] == "moderation_failed"
                    else settings.kafka_topic
                )
                with PUBLISH_DURATION.time():
                    await publish(
                        producer, topic, event["payload"], fields["task_id"], trace_id.get()
                    )
                await repository.mark_published(event["event_id"])
            except Exception:
                logger.exception("Outbox publication failed", extra=fields)
                raise
            finally:
                trace_id.reset(token)
    PUBLICATIONS.labels("published").inc()
    token = trace_id.set(event["trace_id"])
    try:
        logger.info("Outbox event published", extra=fields)
    finally:
        trace_id.reset(token)
    return True


async def run(
    pool: asyncpg.Pool, producer: AIOKafkaProducer, stop: asyncio.Event
) -> None:
    next_sample = 0.0
    stuck_seconds = int(os.getenv("QUEUE_STUCK_SECONDS", "300"))
    while not stop.is_set():
        try:
            if time.monotonic() >= next_sample:
                stats = await collect_queue_stats(pool, stuck_seconds)
                OUTBOX_PENDING.set(stats["unpublished"])
                OUTBOX_AGE.set(stats["oldest_outbox_age_seconds"])
                next_sample = time.monotonic() + 1
            if not await relay_event(pool, producer):
                await wait_for_shutdown(stop, 0.25)
        except Exception:
            PUBLICATIONS.labels("error").inc()
            logger.exception("Relay iteration failed")
            await wait_for_shutdown(stop, 1)


async def main() -> None:
    configure_logging("relay")
    stop = shutdown_event()
    start_metrics(8001)
    async with create_pool() as pool, create_producer() as producer:
        await run(pool, producer, stop)


if __name__ == "__main__":
    asyncio.run(main())
