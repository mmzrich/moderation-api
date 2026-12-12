import asyncio
import fcntl
import json
from datetime import UTC, datetime
from pathlib import Path

import asyncpg

from database import connect


async def metrics():
    async with connect() as connection:
        row = await connection.fetchrow(
            """
            SELECT count(*) AS pending,
                   coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
                       AS oldest_pending_seconds,
                   (SELECT count(*) FROM outbox WHERE published_at IS NULL) AS unpublished,
                   (SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
                    FROM outbox WHERE published_at IS NULL) AS oldest_unpublished_seconds,
                   (SELECT count(*) FROM moderation_results
                    WHERE status = 'failed' AND processed_at >= now() - interval '1 hour')
                       AS failed_last_hour
            FROM moderation_results WHERE status = 'pending'
            """
        )
        return {**row, "alert": row["oldest_pending_seconds"] > 600}


def main():
    path = Path("logs/moderation_monitor.log")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as log:
        try:
            fcntl.flock(log, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        record = {"time": datetime.now(UTC).isoformat()}
        try:
            record.update(ok=True, **asyncio.run(metrics()))
        except (
            OSError,
            asyncpg.PostgresError,
            asyncpg.InterfaceError,
            ValueError,
        ) as exc:
            record.update(ok=False, error=str(exc) or type(exc).__name__)
        log.write(json.dumps(record) + "\n")


if __name__ == "__main__":
    main()
