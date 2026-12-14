
import asyncio
import os

import asyncpg
import pytest
from fastapi.testclient import TestClient
from redis.asyncio import Redis

from main import app
from repositories.database import DATABASE_URL
from repositories.redis_storage import RedisStorage
from unittest.mock import AsyncMock, patch


client = TestClient(app)


@pytest.mark.integration
def test_close_deletes_results_and_cache(db_records):
    """Closing an item deletes DB results and Redis cache."""

    item_id = db_records["item_id"]

    async def prepare():
        conn = await asyncpg.connect(DATABASE_URL)
        redis = Redis.from_url(
            os.getenv("REDIS_URL", "redis://localhost:6379/0")
        )

        try:
            task_id = await conn.fetchval(
                """
                INSERT INTO moderation_results (item_id, status)
                VALUES ($1, 'pending')
                RETURNING id
                """,
                item_id,
            )

            storage = RedisStorage(redis)
            await storage.set(
                task_id,
                {
                    "task_id": task_id,
                    "status": "completed",
                    "is_violation": True,
                    "error_message": None,
                },
            )

            return task_id
        finally:
            await conn.close()
            await redis.aclose()

    task_id = asyncio.run(prepare())

    # Close the item through the API.
    response = client.post(
        "/close",
        params={"item_id": item_id},
    )

    assert response.status_code == 200
    assert response.json() is True

    async def verify():
        conn = await asyncpg.connect(DATABASE_URL)
        redis = Redis.from_url(
            os.getenv("REDIS_URL", "redis://localhost:6379/0")
        )

        try:
            is_closed = await conn.fetchval(
                "SELECT is_closed FROM items WHERE id = $1",
                item_id,
            )

            result = await conn.fetchrow(
                "SELECT id FROM moderation_results WHERE id = $1",
                task_id,
            )

            cache = await RedisStorage(redis).get(task_id)

            assert is_closed is True
            assert result is None
            assert cache is None
        finally:
            await conn.close()
            await redis.aclose()

    asyncio.run(verify())


@pytest.mark.integration
def test_close_missing_item(missing_ids):
    """Unknown item returns 404."""

    response = client.post(
        "/close",
        params={"item_id": missing_ids["item_id"]},
    )

    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}


@pytest.mark.parametrize(
    "item_id",
    ["abc", "-1", "2147483648"],
)
def test_close_invalid_item_id(item_id):
    """Invalid IDs are rejected before accessing the DB."""

    response = client.post(
        "/close",
        params={"item_id": item_id},
    )

    assert response.status_code == 400

@pytest.mark.integration
def test_close_twice(db_records):
    """Closing the same item twice should be safe."""

    item_id = db_records["item_id"]

    first_response = client.post(
        "/close",
        params={"item_id": item_id},
    )
    second_response = client.post(
        "/close",
        params={"item_id": item_id},
    )

    assert first_response.status_code == 200
    assert first_response.json() is True

    assert second_response.status_code == 200
    assert second_response.json() is True


@pytest.mark.integration
def test_simple_predict_rejects_closed_item(db_records):
    """Closed items cannot be predicted through simple_predict."""

    item_id = db_records["item_id"]

    close_response = client.post(
        "/close",
        params={"item_id": item_id},
    )
    assert close_response.status_code == 200

    response = client.post(
        "/simple_predict",
        params={"item_id": item_id},
    )

    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}



@pytest.mark.integration
def test_close_redis_unavailable(db_records):
    """Redis failure keeps invalidation pending until a retry."""

    item_id = db_records["item_id"]

    # Create a moderation task for the item.
    task_response = client.post(
        "/async_predict",
        json={"item_id": item_id},
    )
    assert task_response.status_code == 202

    task_id = task_response.json()["task_id"]

    try:
        # Simulate Redis being unavailable.
        with patch(
            "routers.simple_predict.RedisStorage.delete",
            new_callable=AsyncMock,
            side_effect=ConnectionError("Redis unavailable"),
        ):
            response = client.post(
                "/close",
                params={"item_id": item_id},
            )

        assert response.status_code == 503
        assert response.json() == {
            "detail": "Item closed, but cache invalidation failed"
        }

        # Redis is available again: retry the close operation.
        retry_response = client.post(
            "/close",
            params={"item_id": item_id},
        )

        assert retry_response.status_code == 200
        assert retry_response.json() is True

        async def verify():
            conn = await asyncpg.connect(DATABASE_URL)
            try:
                pending = await conn.fetchval(
                    """
                    SELECT COUNT(*)
                    FROM redis_invalidation_queue
                    WHERE item_id = $1
                    """,
                    item_id,
                )

                result = await conn.fetchrow(
                    "SELECT id FROM moderation_results WHERE id = $1",
                    task_id,
                )

                closed = await conn.fetchval(
                    "SELECT is_closed FROM items WHERE id = $1",
                    item_id,
                )

                return pending, result, closed
            finally:
                await conn.close()

        pending, result, closed = asyncio.run(verify())

        assert pending == 0
        assert result is None
        assert closed is True

    finally:
        # Remove Kafka outbox records created by this test.
        async def cleanup():
            conn = await asyncpg.connect(DATABASE_URL)
            try:
                await conn.execute(
                    """
                    DELETE FROM redis_invalidation_queue
                    WHERE item_id = $1
                    """,
                    item_id,
                )
                await conn.execute(
                    """
                    DELETE FROM processed_events
                    WHERE event_id IN (
                        SELECT event_id
                        FROM outbox
                        WHERE (payload->>'item_id')::INTEGER = $1
                    )
                    """,
                    item_id,
                )
                await conn.execute(
                    """
                    DELETE FROM outbox
                    WHERE (payload->>'item_id')::INTEGER = $1
                    """,
                    item_id,
                )
                await conn.execute(
                    """
                    DELETE FROM moderation_results
                    WHERE item_id = $1
                    """,
                    item_id,
                )
            finally:
                await conn.close()

        asyncio.run(cleanup())
