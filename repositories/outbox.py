"""Outbox operations; selections must run within the caller's transaction."""
import asyncpg


class OutboxRepository:
    async def select_unpublished_for_update(self, conn: asyncpg.Connection, limit: int):
        return await conn.fetch(
            """SELECT id, event_id, topic, key, payload, trace_id
               FROM outbox WHERE published_at IS NULL
               ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED""",
            limit,
        )

    async def mark_published(self, conn: asyncpg.Connection, ids: list[int]):
        if ids:
            await conn.execute(
                "UPDATE outbox SET published_at = now() WHERE id = ANY($1::BIGINT[])",
                ids,
            )
