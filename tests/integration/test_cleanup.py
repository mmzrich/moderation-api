import os

import asyncpg
import pytest

from jobs.outbox_cleanup import LOCK_ID, cleanup

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


async def test_cleanup(connection):
    await connection.execute("""
        CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING ALL);
        CREATE TEMP TABLE processed_events (LIKE public.processed_events INCLUDING ALL);
        INSERT INTO outbox (event_id, topic, key, payload, published_at)
        VALUES (gen_random_uuid(), 'topic', 'old', '{}', now() - interval '25 hours'),
               (gen_random_uuid(), 'topic', 'boundary', '{}', now() - interval '24 hours'),
               (gen_random_uuid(), 'topic', 'pending', '{}', NULL);
        INSERT INTO processed_events (event_id, processed_at)
        VALUES (gen_random_uuid(), now() - interval '8 days'),
               (gen_random_uuid(), now() - interval '7 days')
    """)
    other = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    try:
        assert await other.fetchval("SELECT pg_try_advisory_lock($1)", LOCK_ID)
        await cleanup(connection)
        assert await connection.fetchval("SELECT count(*) FROM outbox") == 3
        assert await connection.fetchval("SELECT count(*) FROM processed_events") == 2
    finally:
        await other.close()

    await cleanup(connection)
    assert await connection.fetchval(
        "SELECT array_agg(key ORDER BY key) FROM outbox"
    ) == ["boundary", "pending"]
    assert await connection.fetchval(
        "SELECT array_agg(now() - processed_at) = ARRAY[interval '7 days'] FROM processed_events"
    )
