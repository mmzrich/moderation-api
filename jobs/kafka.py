import os
from contextlib import asynccontextmanager

BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


@asynccontextmanager
async def running(client):
    try:
        await client.start()
        yield client
    finally:
        await client.stop()
