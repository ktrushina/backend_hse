import asyncpg
import logging
import os

from redis.asyncio import Redis
from repositories.redis_storage import RedisStorage

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query
from jobs.audit import write_prediction

from repositories.database import get_db_connection
from repositories.items import ItemRepository
from routers.predict import get_prediction_service
from schemas.predict import PredictionRequest
from services.predict import PredictionService


router = APIRouter()



@router.post(
    "/simple_predict",
    response_model=bool,
    responses={
        400: {
            "description": "Некорректный идентификатор объявления",
        },
        404: {
            "description": "Объявление не найдено",
        },
        500: {
            "description": "Внутренняя ошибка сервиса",
        },
    },
)

async def simple_predict(
    background_tasks: BackgroundTasks,
    item_id: int = Query(ge=0, le=2_147_483_647),
    service: PredictionService = Depends(get_prediction_service),
    conn: asyncpg.Connection = Depends(get_db_connection),
) -> bool:
    """Проверить объявление по его идентификатору."""

    try:
        repository = ItemRepository(conn)

        # Получаем данные объявления и продавца одним запросом
        row = await repository.get_prediction_data(item_id)

        if row is None:
            raise HTTPException(
                status_code=404,
                detail="Item not found",
            )

        # Формируем запрос для существующей модели
        request = PredictionRequest(
            seller_id=row["seller_id"],
            is_verified_seller=row["is_verified_seller"],
            item_id=row["item_id"],
            name=row["name"],
            description=row["description"],
            category=row["category"],
            images_qty=row["images_qty"],
        )

        # Используем бизнес-логику первого ДЗ
        result = service.predict(request)
        background_tasks.add_task(write_prediction, item_id, result, "/simple_predict")
        return result

    except HTTPException:
        raise

    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail="Prediction failed",
        ) from exc


@router.post(
    "/close",
    response_model=bool,
)
async def close_item(
    item_id: int = Query(ge=0, le=2_147_483_647),
    conn: asyncpg.Connection = Depends(get_db_connection),
) -> bool:
    """Close an item and delete its saved moderation results."""

    repository = ItemRepository(conn)

    try:
        # Update the item and delete its results atomically.
        async with conn.transaction():
            deleted_task_ids = await repository.close(item_id)

            if deleted_task_ids is None:
                raise HTTPException(
                    status_code=404,
                    detail="Item not found",
                )

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail="Failed to close item",
        ) from exc

    # Delete cached results only after the DB transaction commits.
    redis_client = Redis.from_url(
        os.getenv("REDIS_URL", "redis://localhost:6379/0"),
        socket_connect_timeout=1,
        socket_timeout=1,
    )

    try:
        storage = RedisStorage(redis_client)


        for task_id in deleted_task_ids:
            # First delete the Redis key.
            await storage.delete(task_id)

            # Remove the queue record only after successful deletion.
            await conn.execute(
                """
                DELETE FROM redis_invalidation_queue
                WHERE task_id = $1 AND item_id = $2
                """,
                task_id,
                item_id,
            )


    except Exception as exc:
        logging.getLogger(__name__).exception(
            "Failed to invalidate Redis cache for item %s",
            item_id,
        )
        raise HTTPException(
            status_code=503,
            detail="Item closed, but cache invalidation failed",
        ) from exc
    finally:
        await redis_client.aclose()

    return True
