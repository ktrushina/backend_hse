
import asyncio
from unittest.mock import AsyncMock

from repositories.cached_moderation import CachedModerationRepository


def test_cache_hit_skips_database():
    cache = AsyncMock()
    cache.lookup.return_value = ({
        "task_id": 12,
        "status": "completed",
        "is_violation": True,
        "error_message": None,
    }, "current-run")
    connect = AsyncMock()

    repository = CachedModerationRepository(cache, connect_db=connect)

    result = asyncio.run(repository.get_task(12))

    assert result["is_violation"] is True
    cache.lookup.assert_awaited_once_with(12)
    connect.assert_not_awaited()


def test_cache_miss_reads_database_and_writes_cache():
    cache = AsyncMock()
    cache.lookup.return_value = (None, "current-run")

    db_row = {
        "task_id": 12,
        "status": "completed",
        "is_violation": True,
        "error_message": None,
    }

    conn = AsyncMock()
    conn.fetchrow.return_value = db_row

    connect = AsyncMock(return_value=conn)

    repository = CachedModerationRepository(cache, connect_db=connect)

    result = asyncio.run(repository.get_task(12))

    assert result == db_row
    cache.lookup.assert_awaited_once_with(12)
    connect.assert_awaited_once()
    cache.set.assert_awaited_once_with(12, db_row, run_id="current-run")
    conn.close.assert_awaited_once()


def test_cache_invalidation():
    cache = AsyncMock()
    repository = CachedModerationRepository(cache)

    asyncio.run(repository.invalidate(12))

    cache.delete.assert_awaited_once_with(12)


def test_close_invalidation_acknowledges_only_successful_redis_deletes():
    from contextlib import asynccontextmanager
    from unittest.mock import Mock

    import pytest

    from repositories.cached_moderation import CacheInvalidationFailed

    conn = AsyncMock()
    cache = Mock(delete=AsyncMock(side_effect=[None, ConnectionError()]))

    @asynccontextmanager
    async def database():
        yield conn

    repository = CachedModerationRepository(cache)
    with pytest.raises(CacheInvalidationFailed):
        asyncio.run(repository.invalidate_closed_item(database, item_id=5, task_ids=[12, 13]))

    assert [call.args for call in cache.delete.await_args_list] == [(12,), (13,)]
    conn.execute.assert_awaited_once()
    assert conn.execute.await_args.args[1:] == (12, 5)


def test_read_during_redis_outage_does_not_fill_cache_on_reconnection():
    cache = AsyncMock()
    cache.lookup.side_effect = ConnectionError("Redis unavailable")
    row = {"task_id": 12, "status": "completed"}
    conn = AsyncMock()
    conn.fetchrow.return_value = row

    repository = CachedModerationRepository(cache, connect_db=AsyncMock(return_value=conn))

    assert asyncio.run(repository.get_task(12)) == row
    cache.set.assert_not_awaited()
