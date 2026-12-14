
"""Repository with Redis cache-aside for moderation results"""

import logging

import asyncpg

from repositories.database import DATABASE_URL
from repositories.moderation import ModerationRepository
from repositories.redis_storage import RedisStorage

logger = logging.getLogger(__name__)


class CachedModerationRepository:
    def __init__(self, cache: RedisStorage, connect=None):
        self.cache = cache
        self.connect = connect or asyncpg.connect

    async def get_task(self, task_id: int) -> dict | None:
        # 1. Сначала ищем результат в redis
        try:
            cached = await self.cache.get(task_id)
            if cached is not None:
                return cached
        except Exception:
            # Redis — доп хранилище
            # При его сбое продолжаем работать через postgresql
            logger.warning("Redis read failed", exc_info=True)

        # 2. Только при cache miss обращаемся к postgresql
        conn = await self.connect(DATABASE_URL)
        try:
            row = await ModerationRepository(conn).get_task(task_id)
        finally:
            await conn.close()

        if row is None:
            return None

        result = dict(row)

        # 3. Кэшируем только завершённые задачи
        # Pending не кэшируем, чтобы не хранить устаревший статус
        if result["status"] in ("completed", "failed"):
            try:
                await self.cache.set(task_id, result)
            except Exception:
                logger.warning("Redis write failed", exc_info=True)

        return result

    async def invalidate(self, task_id: int) -> None:
        await self.cache.delete(task_id)
