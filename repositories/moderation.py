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

    async def get_job(self, task_id: int, *, lock: bool = False):
        sql = "SELECT item_id, status, created_at FROM moderation_results WHERE id = $1"
        return await self.conn.fetchrow(sql + (" FOR UPDATE" if lock else ""), task_id)

    async def was_processed(self, event_id: UUID) -> bool:
        return await self.conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM processed_events WHERE event_id = $1)", event_id,
        )

    async def record_processed(self, event_id: UUID) -> bool:
        return await self.conn.fetchval(
            """INSERT INTO processed_events(event_id) VALUES ($1)
               ON CONFLICT DO NOTHING RETURNING event_id""",
            event_id,
        ) is not None

    async def complete(self, task_id: int, violation: bool):
        return await self.conn.fetchval(
            """UPDATE moderation_results
               SET status = 'completed', is_violation = $2, error_message = NULL,
                   processed_at = clock_timestamp()
               WHERE id = $1
               RETURNING created_at""",
            task_id, violation,
        )

    async def fail(self, task_id: int, item_id: int, message: str, *, event_id: UUID | None):
        return await self.conn.fetchval(
            """UPDATE moderation_results
               SET status = 'failed', is_violation = NULL, error_message = $3,
                   processed_at = clock_timestamp()
               WHERE id = $1 AND item_id = $2 AND status = 'pending'
                 AND ($4::uuid IS NULL OR EXISTS (
                     SELECT 1 FROM outbox
                     WHERE event_id = $4 AND payload->>'task_id' = $1::text
                       AND payload->>'item_id' = $2::text
                 ))
               RETURNING created_at""",
            task_id, item_id, message[:2000], event_id,
        )
