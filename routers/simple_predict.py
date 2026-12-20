import logging

import config
from observability.metrics import CACHE_REQUESTS_TOTAL
from repositories.redis_storage import RedisStorage, redis_client

from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    HTTPException,
    Query,
    Request,
)
from jobs.audit import write_prediction

from repositories.database import db_connection
from repositories.items import ItemRepository
from routers.predict import get_prediction_service
from schemas.predict import PredictionRequest
from services.predict import PredictionService
from services.model_runner import ModelOverloaded, run_model_prediction


router = APIRouter()
logger = logging.getLogger(__name__)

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
        503: {
            "description": "Модель перегружена или не успела выполнить предсказание",
        },
    },
)
async def simple_predict(
    background_tasks: BackgroundTasks,
    http_request: Request,
    item_id: int = Query(ge=0, le=2_147_483_647),
    service: PredictionService = Depends(get_prediction_service),
) -> bool:
    """Predict an item's moderation result using PostgreSQL data."""

    # Check that the item still exists and is open before considering the cache.
    try:
        async with db_connection(http_request) as conn:
            repository = ItemRepository(conn)
            row = await repository.get_prediction_data(item_id)

    except HTTPException:
        raise

    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail="Prediction failed",
        ) from exc

    # 2. Check whether the item exists and is open.
    if row is None:
        raise HTTPException(
            status_code=404,
            detail="Item not found",
        )

    # 3. Build the model request.
    request = PredictionRequest(
        seller_id=row["seller_id"],
        is_verified_seller=row["is_verified_seller"],
        item_id=row["item_id"],
        name=row["name"],
        description=row["description"],
        category=row["category"],
        images_qty=row["images_qty"],
    )

    # The current rule uses verification status and image count. Include those
    # inputs and a rule version so DB updates cannot return an obsolete result.
    key = (
        f"moderation:prediction:v1:{item_id}:"
        f"{int(request.is_verified_seller)}:{request.images_qty}"
    )
    cache = getattr(http_request.app.state, "redis", None)
    # Fault injection must exercise inference even when the cache is warm.
    use_cache = config.MODEL_CACHE_ENABLED and cache is not None and config.MODEL_FAILURE_RATE == 0
    result = None
    if use_cache:
        try:
            cached = await cache.get(key)
            if cached in (b"0", b"1"):
                result = cached == b"1"
                CACHE_REQUESTS_TOTAL.labels(result="hit").inc()
            else:
                CACHE_REQUESTS_TOTAL.labels(result="miss").inc()
        except Exception:
            CACHE_REQUESTS_TOTAL.labels(result="error").inc()
            logger.warning("Prediction cache read failed", exc_info=True)

    # Run inference after returning the connection to the pool.
    try:
        if result is None:
            result = await run_model_prediction(
                service, request, limiter=getattr(http_request.app.state, "model_limiter", None),
            )
            if use_cache:
                try:
                    await cache.set(key, int(result), ex=RedisStorage.DEFAULT_TTL)
                except Exception:
                    CACHE_REQUESTS_TOTAL.labels(result="error").inc()
                    logger.warning("Prediction cache write failed", exc_info=True)

    except ModelOverloaded:
        raise

    except TimeoutError as exc:
        raise HTTPException(
            status_code=503,
            detail=(
                "Model prediction timed out. "
                "Try asynchronous moderation via /async_predict."
            ),
        ) from exc

    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail="Prediction failed",
        ) from exc

    # 5. Schedule audit logging only for successful predictions.
    background_tasks.add_task(
        write_prediction,
        item_id,
        result,
        "/simple_predict",
    )

    return result


@router.post(
    "/close",
    response_model=bool,
)
async def close_item(
    request: Request,
    item_id: int = Query(ge=0, le=2_147_483_647),
) -> bool:
    """Close an item and delete its saved moderation results."""

    try:
        # Update the item and delete its results atomically.
        async with db_connection(request) as conn, conn.transaction():
            deleted_task_ids = await ItemRepository(conn).close(item_id)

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
    client = redis_client()

    try:
        storage = RedisStorage(client)


        for task_id in deleted_task_ids:
            # First delete the Redis key.
            await storage.delete(task_id)

            # Remove the queue record only after successful deletion.
            async with db_connection(request) as conn:
                await conn.execute(
                    """DELETE FROM redis_invalidation_queue
                       WHERE task_id = $1 AND item_id = $2""",
                    task_id, item_id,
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
        await client.aclose()

    return True
