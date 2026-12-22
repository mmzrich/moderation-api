import asyncio

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from settings import settings


def create_producer() -> AIOKafkaProducer:
    return AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        acks="all",
        request_timeout_ms=5000,
    )


def create_consumer() -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )


async def publish(
    producer: AIOKafkaProducer, topic: str, payload: str, key: str, trace_id: str
) -> None:
    await asyncio.wait_for(
        producer.send_and_wait(
            topic,
            value=payload.encode(),
            key=key.encode(),
            headers=[("trace_id", trace_id.encode())],
        ),
        timeout=6,
    )
