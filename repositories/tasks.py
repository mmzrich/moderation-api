import json
from uuid import UUID, uuid4

import asyncpg


class TasksRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def lock_open_item(self, item_id: int) -> bool:
        item = await self.connection.fetchval(
            """
            SELECT id FROM advertisements
            WHERE id = $1 AND closed_at IS NULL
            FOR UPDATE
            """,
            item_id,
        )
        return item is not None

    async def create(self, task_id: UUID, item_id: int) -> None:
        await self.connection.execute(
            "INSERT INTO moderation_results (task_id, item_id) VALUES ($1, $2)",
            task_id,
            item_id,
        )

    async def get(self, task_id: UUID) -> asyncpg.Record | None:
        return await self.connection.fetchrow(
            """
            SELECT task_id, item_id, status, has_violations, error, created_at, updated_at
            FROM moderation_results
            WHERE task_id = $1
            """,
            task_id,
        )

    async def status(
        self, task_id: UUID, item_id: int, *, lock: bool = False
    ) -> str | None:
        query = """
            SELECT status
            FROM moderation_results
            WHERE task_id = $1 AND item_id = $2
        """
        if lock:
            query += " FOR UPDATE"
        return await self.connection.fetchval(query, task_id, item_id)

    async def finish(
        self, task_id: UUID, has_violations: bool | None, error: str | None
    ) -> None:
        await self.connection.execute(
            """
            UPDATE moderation_results
            SET status = CASE WHEN $3::text IS NULL THEN 'completed' ELSE 'failed' END,
                has_violations = $2, error = $3, updated_at = now()
            WHERE task_id = $1
            """,
            task_id,
            has_violations,
            error,
        )

    async def enqueue(
        self,
        task_id: UUID,
        item_id: int,
        trace_id: str,
        *,
        failure: str | None = None,
        original_event_id: UUID | None = None,
    ) -> None:
        event_id = uuid4()
        payload = {
            "event_id": str(event_id),
            "task_id": str(task_id),
            "item_id": item_id,
        }
        kind = "moderation_requested"
        if failure is not None:
            kind = "moderation_failed"
            payload.update(error=failure, original_event_id=str(original_event_id))
        await self.connection.execute(
            """
            INSERT INTO outbox (event_id, task_id, kind, payload, trace_id)
            VALUES ($1, $2, $3, $4::jsonb, $5)
            """,
            event_id,
            task_id,
            kind,
            json.dumps(payload),
            trace_id,
        )

    async def record_processed(self, event_id: UUID, task_id: UUID) -> bool:
        return await self.connection.fetchval(
            """
            INSERT INTO processed_events (event_id, task_id)
            VALUES ($1, $2)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING true
            """,
            event_id,
            task_id,
        ) is True

    async def audit(self, task_id: UUID, trace_id: str, *, submitted: bool) -> None:
        await self.connection.execute(
            """
            INSERT INTO moderation_audit (task_id, action, has_violations, trace_id)
            SELECT task_id,
                   CASE WHEN $3 THEN 'submitted' ELSE status END,
                   CASE WHEN $3 THEN NULL ELSE has_violations END,
                   $2
            FROM moderation_results
            WHERE task_id = $1 AND ($3 OR status IN ('completed', 'failed'))
            FOR KEY SHARE
            ON CONFLICT (task_id, action) DO NOTHING
            """,
            task_id,
            trace_id,
            submitted,
        )

    async def queue_stats(self, stuck_seconds: int) -> asyncpg.Record:
        return await self.connection.fetchrow(
            """
            SELECT count(*) AS pending,
                   count(*) FILTER (
                       WHERE created_at < now() - $1::integer * INTERVAL '1 second'
                   ) AS stuck
            FROM moderation_results
            WHERE status = 'pending'
            """,
            stuck_seconds,
        )

    async def try_cleanup_lock(self) -> bool:
        return await self.connection.fetchval(
            "SELECT pg_try_advisory_xact_lock($1::bigint)", 874360527
        )

    async def cleanup(self, retention_days: int) -> tuple[int, int]:
        outbox = await self.connection.fetchval(
            """
            WITH expired AS (
                SELECT event_id FROM outbox
                WHERE published_at < now() - $1::integer * INTERVAL '1 day'
                FOR UPDATE SKIP LOCKED
            ), deleted AS (
                DELETE FROM outbox USING expired WHERE outbox.event_id = expired.event_id
                RETURNING 1
            )
            SELECT count(*) FROM deleted
            """,
            retention_days,
        )
        processed = await self.connection.fetchval(
            """
            WITH expired AS (
                SELECT event_id FROM processed_events
                WHERE processed_at < now() - $1::integer * INTERVAL '1 day'
                FOR UPDATE SKIP LOCKED
            ), deleted AS (
                DELETE FROM processed_events USING expired
                WHERE processed_events.event_id = expired.event_id
                RETURNING 1
            )
            SELECT count(*) FROM deleted
            """,
            retention_days,
        )
        return outbox, processed


class OutboxRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def next_event(self) -> asyncpg.Record | None:
        return await self.connection.fetchrow(
            """
            SELECT event_id, task_id, kind, payload, trace_id
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
            """
        )

    async def mark_published(self, event_id: UUID) -> None:
        await self.connection.execute(
            "UPDATE outbox SET published_at = now() WHERE event_id = $1", event_id
        )

    async def stats(self) -> asyncpg.Record:
        return await self.connection.fetchrow(
            """
            SELECT count(*) AS pending,
                   COALESCE(EXTRACT(EPOCH FROM (now() - min(created_at))), 0)
                       AS oldest_age_seconds
            FROM outbox
            WHERE published_at IS NULL
            """
        )
