"""Create a non-destructive, repeatable set of open items for the k6 scenario."""
import asyncio

import asyncpg

from repositories.database import DATABASE_URL


FIRST_ID = 2_000_000_000
ITEM_COUNT = 1000


async def main():
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        async with conn.transaction():
            await conn.execute(
                """INSERT INTO users(id, first_name, last_name, is_verified)
                   VALUES ($1, 'k6', 'Reliability', false)
                   ON CONFLICT (id) DO NOTHING""",
                FIRST_ID,
            )
            await conn.execute(
                """INSERT INTO items(id, seller_id, name, description, category, images_qty)
                   SELECT id, $1, 'k6 item ' || id, 'Reliability load test', 1, id % 4
                   FROM generate_series($1::int, $2::int) AS id
                   ON CONFLICT (id) DO NOTHING""",
                FIRST_ID, FIRST_ID + ITEM_COUNT - 1,
            )
            count = await conn.fetchval(
                """SELECT count(*) FROM items
                   WHERE id BETWEEN $1 AND $2 AND seller_id = $1 AND NOT is_closed
                     AND name = 'k6 item ' || id""",
                FIRST_ID, FIRST_ID + ITEM_COUNT - 1,
            )
            if count != ITEM_COUNT:
                raise RuntimeError("Load test item IDs conflict with existing or closed items")
    finally:
        await conn.close()
    print(f"Seeded {ITEM_COUNT} open items starting at {FIRST_ID}")


if __name__ == "__main__":
    asyncio.run(main())
