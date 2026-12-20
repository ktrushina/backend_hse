"""SQL operations for moderation jobs and the transactional outbox."""
from uuid import UUID
import json
import asyncpg

TOPIC = 'moderation.requests'


class ModerationRepository:
    def __init__(self, conn: asyncpg.Connection):
        self.conn = conn

    async def create_task(self, item_id: int) -> int:
        return await self.conn.fetchval(
            "INSERT INTO moderation_results(item_id, status) VALUES ($1, 'pending') RETURNING id",
            item_id,
        )

    async def create_event(
        self, event_id: UUID, task_id: int, item_id: int, created_at: str, *,
        trace_id: str | None = None,
    ):
        await self.conn.execute(
            """INSERT INTO outbox(event_id, topic, key, payload, trace_id)
               VALUES ($1, $2, $3, $4::jsonb, $5)""",
            event_id, TOPIC, str(item_id),
            json.dumps({
                'event_id': str(event_id), 'task_id': task_id,
                'item_id': item_id, 'created_at': created_at,
            }),
            trace_id,
        )

    async def get_task(self, task_id: int):
        return await self.conn.fetchrow(
            """SELECT id AS task_id, status, is_violation, error_message
               FROM moderation_results WHERE id = $1""",
            task_id,
        )
