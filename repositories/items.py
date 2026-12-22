import asyncpg

from schemas.prediction import PredictionRequest
from settings import settings


class ItemsRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def create(
        self,
        *,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int = 0,
    ) -> int:
        return await self.connection.fetchval(
            """
            INSERT INTO advertisements (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id,
            name,
            description,
            category,
            images_qty,
        )

    async def get(self, item_id: int) -> asyncpg.Record | None:
        return await self.connection.fetchrow(
            """
            SELECT id, seller_id, name, description, category, images_qty
            FROM advertisements
            WHERE id = $1
            """,
            item_id,
        )

    async def get_for_prediction(self, item_id: int) -> PredictionRequest | None:
        row = await self.connection.fetchrow(
            """
            SELECT
                i.seller_id AS seller_id,
                u.is_verified AS is_verified_seller,
                i.id AS item_id,
                i.name AS name,
                i.description AS description,
                i.category AS category,
                i.images_qty AS images_qty
            FROM advertisements AS i
            JOIN users AS u ON u.id = i.seller_id
            WHERE i.id = $1 AND i.closed_at IS NULL
            """,
            item_id,
        )
        if row is None:
            return None
        return PredictionRequest(**dict(row))

    async def close(self, item_id: int) -> bool:
        async with self.connection.transaction():
            # Lock the advertisement before touching its moderation results.
            closed_id = await self.connection.fetchval(
                """
                UPDATE advertisements
                SET closed_at = COALESCE(closed_at, CURRENT_TIMESTAMP)
                WHERE id = $1
                RETURNING id
                """,
                item_id,
            )
            if closed_id is None:
                return False
            await self.connection.execute(
                "DELETE FROM moderation_results WHERE item_id = $1",
                item_id,
            )
        return True


class ItemsReader:
    """Acquire a pooled connection only when PostgreSQL work is required."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    async def get_for_prediction(self, item_id: int) -> PredictionRequest | None:
        async with self.pool.acquire(timeout=settings.db_timeout) as connection:
            return await ItemsRepository(connection).get_for_prediction(item_id)

    async def close(self, item_id: int) -> bool:
        async with self.pool.acquire(timeout=settings.db_timeout) as connection:
            return await ItemsRepository(connection).close(item_id)
