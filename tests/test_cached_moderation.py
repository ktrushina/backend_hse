
import asyncio
from unittest.mock import AsyncMock

from repositories.cached_moderation import CachedModerationRepository


def test_cache_hit_skips_database():
    cache = AsyncMock()
    cache.get.return_value = {
        "task_id": 12,
        "status": "completed",
        "is_violation": True,
        "error_message": None,
    }
    connect = AsyncMock()

    repository = CachedModerationRepository(cache, connect=connect)

    result = asyncio.run(repository.get_task(12))

    assert result["is_violation"] is True
    cache.get.assert_awaited_once_with(12)
    connect.assert_not_awaited()


def test_cache_miss_reads_database_and_writes_cache():
    cache = AsyncMock()
    cache.get.return_value = None

    db_row = {
        "task_id": 12,
        "status": "completed",
        "is_violation": True,
        "error_message": None,
    }

    conn = AsyncMock()
    conn.fetchrow.return_value = db_row

    connect = AsyncMock(return_value=conn)

    repository = CachedModerationRepository(cache, connect=connect)

    result = asyncio.run(repository.get_task(12))

    assert result == db_row
    cache.get.assert_awaited_once_with(12)
    connect.assert_awaited_once()
    cache.set.assert_awaited_once_with(12, db_row)
    conn.close.assert_awaited_once()


def test_cache_invalidation():
    cache = AsyncMock()
    repository = CachedModerationRepository(cache)

    asyncio.run(repository.invalidate(12))

    cache.delete.assert_awaited_once_with(12)
