import asyncio

from database import connect


async def seed():
    async with connect() as db, db.transaction():
        await db.execute("""
            INSERT INTO users (id, first_name, last_name)
            VALUES (1000000000, 'Load', 'Test') ON CONFLICT DO NOTHING
        """)
        await db.execute("""
            INSERT INTO items (id, seller_id, name, description, category, images_qty)
            SELECT n, 1000000000, 'Стол', 'Новый', 1, n % 2
            FROM generate_series(1000000001, 1000001000) n
            ON CONFLICT DO NOTHING
        """)


if __name__ == "__main__":
    asyncio.run(seed())
