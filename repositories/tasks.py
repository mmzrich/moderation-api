import json
from uuid import uuid4

import asyncpg

TOPIC = "moderation.requests"


async def enqueue(connection: asyncpg.Connection, item_id: int) -> int | None:
    async with connection.transaction():
        task = await connection.fetchrow(
            """
            INSERT INTO moderation_results (item_id)
            SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR SHARE
            RETURNING id, created_at
            """,
            item_id,
        )
        if task is None:
            return None

        event_id = uuid4()
        payload = {
            "event_id": str(event_id),
            "task_id": task["id"],
            "item_id": item_id,
            "created_at": task["created_at"].isoformat(),
        }
        await connection.execute(
            "INSERT INTO outbox (event_id, topic, key, payload) VALUES ($1, $2, $3, $4)",
            event_id,
            TOPIC,
            str(item_id),
            json.dumps(payload),
        )
        return task["id"]


async def get_result(connection: asyncpg.Connection, task_id: int):
    return await connection.fetchrow(
        """
        SELECT id AS task_id, status, is_violation, error_message
        FROM moderation_results WHERE id = $1
        """,
        task_id,
    )
