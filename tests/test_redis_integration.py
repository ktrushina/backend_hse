import os

import asyncio
from uuid import uuid4

import pytest
from redis.asyncio import Redis

from repositories.redis_storage import RedisStorage


@pytest.mark.integration
def test_redis_set_get_delete():
    async def check():
        client = Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"))
        storage = RedisStorage(client)
        task_id = uuid4().int

        try:
            expected = {
                "task_id": task_id,
                "status": "completed",
                "is_violation": True,
                "error_message": None,
            }

            await storage.set(task_id, expected, ttl=60)
            assert await storage.get(task_id) == expected

            await storage.delete(task_id)
            assert await storage.get(task_id) is None
        finally:
            await client.aclose()

    asyncio.run(check())


@pytest.mark.integration
def test_redis_ttl():
    async def check():
        client = Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"))
        storage = RedisStorage(client)
        task_id = uuid4().int

        try:
            await storage.set(
                task_id,
                {"status": "completed"},
                ttl=2,
            )

            ttl = await client.ttl(storage._key(task_id))
            assert 0 < ttl <= 2

            await asyncio.sleep(2.1)

            assert await storage.get(task_id) is None
        finally:
            await storage.delete(task_id)
            await client.aclose()

    asyncio.run(check())


@pytest.mark.integration
def test_result_from_another_redis_process_is_a_miss():
    async def check():
        async with Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0")) as client:
            storage = RedisStorage(client)
            task_id = uuid4().int
            try:
                await storage.set(task_id, {"status": "completed"}, run_id="previous-process")
                assert await client.exists(storage._key(task_id))
                assert await storage.get(task_id) is None
                await storage.set(task_id, {"status": "completed"})
                assert await storage.get(task_id) == {"status": "completed"}
            finally:
                await storage.delete(task_id)

    asyncio.run(check())
