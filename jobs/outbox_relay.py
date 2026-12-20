import asyncio
import logging

from aiokafka import AIOKafkaProducer
from prometheus_client import Gauge, start_http_server

from database import connect
from jobs.kafka import BROKERS, running
from tracing import configure_logging, trace

logger = logging.getLogger(__name__)


async def publish_one(connection, producer) -> bool:
    async with connection.transaction():
        row = await connection.fetchrow(
            """
            SELECT event_id, topic, key, payload, trace_id FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED
            """
        )
        if row is None:
            return False
        with trace(row["trace_id"] or str(row["event_id"])) as request_id:
            await producer.send_and_wait(
                row["topic"],
                row["payload"].encode(),
                key=row["key"].encode(),
                headers=[("trace_id", request_id.encode())],
            )
            await connection.execute(
                "UPDATE outbox SET published_at = now() WHERE event_id = $1",
                row["event_id"],
            )
            logger.info("Published event %s to %s", row["event_id"], row["topic"])
        return True


unpublished = Gauge("outbox_unpublished", "Unpublished events")
oldest = Gauge("outbox_oldest_unpublished_age_seconds", "Oldest unpublished event age")


async def update_metrics(db):
    count, age = await db.fetchrow("""
        SELECT count(*), coalesce(extract(epoch FROM now() - min(created_at)), 0)
        FROM outbox WHERE published_at IS NULL
    """)
    unpublished.set(count)
    oldest.set(age)


async def monitor():
    while True:
        try:
            async with connect() as db:
                while True:
                    await update_metrics(db)
                    await asyncio.sleep(2)
        except Exception:
            logger.exception("Outbox metrics unavailable")
            unpublished.set(float("nan"))
            oldest.set(float("nan"))
            await asyncio.sleep(2)


async def main():
    start_http_server(8002)
    await asyncio.gather(monitor(), publish())


async def publish():
    while True:
        producer = AIOKafkaProducer(bootstrap_servers=BROKERS, acks="all")
        try:
            async with running(producer), connect() as connection:
                while True:
                    if not await publish_one(connection, producer):
                        await asyncio.sleep(0.5)
        except Exception:
            logger.exception("Outbox publication failed")
        await asyncio.sleep(2)


if __name__ == "__main__":
    configure_logging("relay")
    asyncio.run(main())
