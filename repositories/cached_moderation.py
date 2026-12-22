"""Repository with Redis cache-aside for moderation results."""

import logging
from contextlib import asynccontextmanager

from observability.metrics import CACHE_REQUESTS_TOTAL
from clients.postgres import ConnectionFactory, connect
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository
from repositories.redis_storage import RedisStorage


logger = logging.getLogger(__name__)


class CacheInvalidationFailed(Exception):
    pass


class CachedModerationRepository:

    def __init__(self, cache: RedisStorage, connect_db=connect):
        self.cache = cache
        self.connect = connect_db

    @asynccontextmanager
    async def connection(self):
        conn = await self.connect()
        try:
            yield conn
        finally:
            await conn.close()

    async def get_task(self, task_id: int, *, connection=None) -> dict | None:
        """Get moderation result from Redis or PostgreSQL."""

        # 1. First, try to read the result from Redis.
        try:
            cached = await self.cache.get(task_id)

            if cached is not None:
                # Cache hit: return without querying PostgreSQL.
                CACHE_REQUESTS_TOTAL.labels(result="hit").inc()
                return cached

            # Cache miss: the key is absent.
            CACHE_REQUESTS_TOTAL.labels(result="miss").inc()

        except Exception:
            # Redis is optional: fall back to PostgreSQL.
            CACHE_REQUESTS_TOTAL.labels(result="error").inc()

            logger.warning(
                "Redis read failed",
                exc_info=True,
            )

        # 2. Read the result from PostgreSQL.
        async with (connection if connection is not None else self.connection()) as conn:
            row = await ModerationRepository(conn).get_task(task_id)

        if row is None:
            return None

        result = dict(row)

        # 3. Cache only completed or failed tasks.
        # Pending tasks are not cached to avoid stale statuses.
        if result["status"] in ("completed", "failed"):
            try:
                await self.cache.set(task_id, result)

            except Exception:
                CACHE_REQUESTS_TOTAL.labels(result="error").inc()

                logger.warning(
                    "Redis write failed",
                    exc_info=True,
                )

        return result

    async def invalidate(self, task_id: int) -> None:
        """Remove a cached moderation result."""
        await self.cache.delete(task_id)


    async def invalidate_closed_item(
        self, database: ConnectionFactory, item_id: int, task_ids: list[int],
    ) -> None:
        # Each acknowledgement follows a successful, idempotent Redis delete.
        # A failed operation leaves the remaining IDs available for retry.
        for task_id in task_ids:
            try:
                await self.invalidate(task_id)
                async with database() as conn:
                    await ItemRepository(conn).acknowledge_invalidation(item_id, task_id)
            except Exception as exc:
                CACHE_REQUESTS_TOTAL.labels(result="error").inc()
                logger.warning("Failed to invalidate cache for item %s", item_id, exc_info=True)
                raise CacheInvalidationFailed from exc
