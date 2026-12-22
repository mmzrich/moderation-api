import argparse
import asyncio

import asyncpg

from settings import settings


async def seed(start_id: int, count: int, seller_id: int) -> None:
    last_id = start_id + count - 1
    connection = await asyncpg.connect(settings.database_url, timeout=5)
    try:
        async with connection.transaction():
            await connection.execute(
                """
                INSERT INTO users (id, first_name, last_name)
                VALUES ($1, 'Load', 'Test')
                ON CONFLICT (id) DO NOTHING
                """,
                seller_id,
            )
            seed_seller = await connection.fetchval(
                """
                SELECT EXISTS (
                    SELECT 1 FROM users
                    WHERE id = $1 AND first_name = 'Load' AND last_name = 'Test'
                      AND is_verified = FALSE
                )
                """,
                seller_id,
            )
            if not seed_seller:
                raise ValueError(f"Seller ID {seller_id} is already in use")

            await connection.execute(
                """
                INSERT INTO advertisements (id, seller_id, name, description, category, images_qty)
                SELECT item_id, $3, 'Load test item ' || item_id, 'Load test', 1, item_id % 2
                FROM generate_series($1::int, $2::int) AS series(item_id)
                ON CONFLICT (id) DO NOTHING
                """,
                start_id,
                last_id,
                seller_id,
            )
            available = await connection.fetchval(
                """
                SELECT count(*) FROM advertisements
                WHERE id BETWEEN $1 AND $2 AND seller_id = $3
                  AND name = 'Load test item ' || id AND closed_at IS NULL
                """,
                start_id,
                last_id,
                seller_id,
            )
            if available != count:
                raise ValueError("The item ID range overlaps existing or closed advertisements")
    finally:
        await connection.close()

    print(f"Seeded {count} advertisements, item IDs {start_id}..{last_id}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed advertisements for k6 load testing")
    parser.add_argument("--start-id", type=int, default=1_000_001)
    parser.add_argument("--count", type=int, default=10_000)
    parser.add_argument("--seller-id", type=int, default=1_000_001)
    args = parser.parse_args()
    if args.start_id < 1 or args.count < 1 or not 1 <= args.seller_id <= 2_147_483_647:
        parser.error("IDs and count must be positive PostgreSQL integers")
    if args.start_id + args.count - 1 > 2_147_483_647:
        parser.error("Item ID range exceeds PostgreSQL integer maximum")
    asyncio.run(seed(args.start_id, args.count, args.seller_id))


if __name__ == "__main__":
    main()
