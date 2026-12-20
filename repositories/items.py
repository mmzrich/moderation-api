import asyncpg

from schemas.prediction import PredictionRequest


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
            INSERT INTO items (seller_id, name, description, category, images_qty)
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
            FROM items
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
            FROM items AS i
            JOIN users AS u ON u.id = i.seller_id
            WHERE i.id = $1 AND NOT i.is_closed
            """,
            item_id,
        )
        if row is None:
            return None
        return PredictionRequest(**dict(row))
