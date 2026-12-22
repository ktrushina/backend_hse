import logging

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request

from clients.postgres import DatabaseUnavailable
from jobs.audit import write_prediction
from repositories.cached_moderation import CacheInvalidationFailed
from repositories.redis_storage import RedisStorage
from routers.dependencies import cache_for, database_for
from routers.predict import get_prediction_service
from services.item_prediction import predict_item
from services.model_runner import ModelOverloaded
from services.moderation import AdvertisementNotFound, close_advertisement
from schemas.identifiers import MAX_ID
from services.predict import PredictionService

router = APIRouter()
logger = logging.getLogger(__name__)


@router.post(
    "/simple_predict",
    response_model=bool,
    responses={
        400: {"description": "Некорректный идентификатор объявления"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Внутренняя ошибка сервиса"},
        503: {"description": "Модель перегружена или не успела выполнить предсказание"},
    },
)
async def simple_predict(
    background_tasks: BackgroundTasks,
    http_request: Request,
    item_id: int = Query(ge=0, le=MAX_ID),
    service: PredictionService = Depends(get_prediction_service),
) -> bool:
    try:
        result = await predict_item(
            item_id, database_for(http_request),
            getattr(http_request.app.state, "redis", None), service,
            getattr(http_request.app.state, "model_limiter", None),
        )
    except (ModelOverloaded, DatabaseUnavailable):
        raise
    except AdvertisementNotFound as exc:
        raise HTTPException(404, "Item not found") from exc
    except TimeoutError as exc:
        raise HTTPException(
            503, "Model prediction timed out. Try asynchronous moderation via /async_predict.",
        ) from exc
    except Exception as exc:
        logger.exception("Prediction failed for item %s", item_id)
        raise HTTPException(500, "Prediction failed") from exc

    background_tasks.add_task(write_prediction, item_id, result, "/simple_predict")
    return result


@router.post("/close", response_model=bool)
async def close_item(request: Request, item_id: int = Query(ge=0, le=MAX_ID)) -> bool:
    try:
        async with cache_for(request) as cache:
            await close_advertisement(database_for(request), RedisStorage(cache), item_id)
    except DatabaseUnavailable:
        raise
    except AdvertisementNotFound as exc:
        raise HTTPException(404, "Item not found") from exc
    except CacheInvalidationFailed as exc:
        raise HTTPException(503, "Item closed, but cache invalidation failed") from exc
    except Exception as exc:
        logger.exception("Failed to close item %s", item_id)
        raise HTTPException(500, "Failed to close item") from exc
    return True
