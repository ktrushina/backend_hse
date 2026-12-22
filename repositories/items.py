
import asyncpg


class ItemRepository:
    def __init__(self, conn: asyncpg.Connection) -> None:
        self.conn = conn

    async def create(
        self,
        item_id: int,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int,
    ) -> int:
        """Добавить объявление в БД."""
        return await self.conn.fetchval(
            """
            INSERT INTO advertisements (
                id, seller_id, name, description,
                category, images_qty
            )
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING id
            """,
            item_id,
            seller_id,
            name,
            description,
            category,
            images_qty,
        )

    async def get_by_id(self, item_id: int):
        """Получить объявление по ID."""
        return await self.conn.fetchrow(
            "SELECT * FROM advertisements WHERE id = $1",
            item_id,
        )

    async def get_prediction_data(self, item_id: int):
        """Получить объявление и продавца одним SQL-запросом"""
        return await self.conn.fetchrow(
            """
            SELECT
                i.id AS item_id,
                i.seller_id,
                i.name,
                i.description,
                i.category,
                i.images_qty,
                u.is_verified AS is_verified_seller
            FROM advertisements AS i
            INNER JOIN users AS u
                ON i.seller_id = u.id
            WHERE i.id = $1
               AND i.is_closed = FALSE
            """,
            item_id,
        )


    async def get_for_update(self, item_id: int):
        return await self.conn.fetchrow(
            "SELECT id, is_closed FROM advertisements WHERE id = $1 FOR UPDATE",
            item_id,
        )

    async def acknowledge_invalidation(self, item_id: int, task_id: int) -> None:
        await self.conn.execute(
            "DELETE FROM redis_invalidation_queue WHERE task_id = $1 AND item_id = $2",
            task_id, item_id,
        )

    async def close(self, item_id: int) -> list[int] | None:
        """Close the item and collect Redis keys for invalidation."""

        # Lock the item to coordinate with the Kafka worker.
        item = await self.get_for_update(item_id)

        if item is None:
            return None

        await self.conn.execute(
            "UPDATE advertisements SET is_closed = TRUE WHERE id = $1",
            item_id,
        )

        # Remove saved moderation results.
        await self.conn.execute(
            """WITH deleted AS (
                   DELETE FROM moderation_results WHERE item_id = $1 RETURNING id
               )
               INSERT INTO redis_invalidation_queue (task_id, item_id)
               SELECT id, $1 FROM deleted
               ON CONFLICT (task_id) DO NOTHING""",
            item_id,
        )

        # Include IDs left from an earlier failed Redis cleanup.
        pending = await self.conn.fetch(
            """
            SELECT task_id
            FROM redis_invalidation_queue
            WHERE item_id = $1
            ORDER BY task_id
            """,
            item_id,
        )

        return [row["task_id"] for row in pending]
