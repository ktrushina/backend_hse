"""HTTP endpoints for queued moderation."""

import logging

from fastapi import APIRouter, HTTPException, Path, Request

from clients.postgres import DatabaseUnavailable
from observability.tracing import TRACE_ID
from repositories.redis_storage import RedisStorage
from routers.dependencies import cache_for, database_for
from schemas.identifiers import MAX_ID
from schemas.moderation import AsyncPredictionRequest, ModerationResult, TaskCreated
from services.moderation import (
    AdvertisementClosed,
    AdvertisementNotFound,
    enqueue_moderation,
    get_moderation_result,
)

router = APIRouter()
logger = logging.getLogger(__name__)
ERRORS = {
    400: {"description": "Некорректный идентификатор"},
    404: {"description": "Объявление или задача не найдены"},
    500: {"description": "Ошибка сервиса"},
    503: {"description": "PostgreSQL временно недоступна"},
}


@router.post(
    '/async_predict', response_model=TaskCreated, status_code=202,
    responses={**ERRORS, 409: {"description": "Объявление закрыто"}},
)
async def async_predict(data: AsyncPredictionRequest, request: Request) -> TaskCreated:
    try:
        task_id = await enqueue_moderation(database_for(request), data.item_id, TRACE_ID.get())
    except DatabaseUnavailable:
        raise
    except AdvertisementNotFound as exc:
        raise HTTPException(404, 'Item not found') from exc
    except AdvertisementClosed as exc:
        raise HTTPException(409, 'Item is closed') from exc
    except Exception as exc:
        logger.exception('Could not enqueue moderation for item %s', data.item_id)
        raise HTTPException(500, 'Could not create moderation task') from exc
    return TaskCreated(task_id=task_id)


@router.get('/moderation_result/{task_id}', response_model=ModerationResult, responses=ERRORS)
async def moderation_result(
    request: Request,
    task_id: int = Path(ge=0, le=MAX_ID),
) -> ModerationResult:
    try:
        async with cache_for(request) as cache:
            result = await get_moderation_result(database_for(request), RedisStorage(cache), task_id)
    except DatabaseUnavailable:
        raise
    except Exception as exc:
        logger.exception('Could not fetch moderation task %s', task_id)
        raise HTTPException(500, 'Could not fetch moderation task') from exc
    if result is None:
        raise HTTPException(404, 'Task not found')
    return ModerationResult(**result)
