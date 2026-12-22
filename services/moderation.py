"""Application operations for submitting, reading and closing moderation tasks."""

import logging
from datetime import datetime, timezone
from uuid import uuid4

from clients.postgres import ConnectionFactory
from repositories.cached_moderation import CachedModerationRepository
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository
from repositories.redis_storage import RedisStorage

logger = logging.getLogger(__name__)


class AdvertisementNotFound(Exception):
    pass


class AdvertisementClosed(Exception):
    pass


async def enqueue_moderation(database: ConnectionFactory, item_id: int, trace_id: str | None) -> int:
    async with database() as conn, conn.transaction():
        item = await ItemRepository(conn).get_for_update(item_id)
        if item is None:
            raise AdvertisementNotFound
        if item["is_closed"]:
            raise AdvertisementClosed

        repository = ModerationRepository(conn)
        task_id = await repository.create_task(item_id)
        await repository.create_event(
            uuid4(), task_id, item_id, datetime.now(timezone.utc).isoformat(),
            trace_id=trace_id,
        )
    logger.info("Enqueued moderation task %s for item %s", task_id, item_id)
    return task_id


async def get_moderation_result(database: ConnectionFactory, cache: RedisStorage, task_id: int):
    return await CachedModerationRepository(cache).get_task(task_id, connection=database())


async def close_advertisement(database: ConnectionFactory, cache: RedisStorage, item_id: int):
    async with database() as conn, conn.transaction():
        task_ids = await ItemRepository(conn).close(item_id)
    if task_ids is None:
        raise AdvertisementNotFound

    await CachedModerationRepository(cache).invalidate_closed_item(database, item_id, task_ids)
