"""Submit background moderation tasks and poll their current status."""
import logging
from datetime import datetime, timezone
from uuid import uuid4

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Path

from repositories.database import get_db_connection
from repositories.moderation import ModerationRepository
from schemas.moderation import AsyncPredictionRequest, TaskCreated, ModerationResult

router = APIRouter()
logger = logging.getLogger(__name__)
ERRORS = {400: {'description': 'Некорректный идентификатор'},
          404: {'description': 'Не найдено'},
          500: {'description': 'Ошибка сервиса'}}


@router.post('/async_predict', response_model=TaskCreated, status_code=202,
             responses=ERRORS)
async def async_predict(
    data: AsyncPredictionRequest,
    conn: asyncpg.Connection = Depends(get_db_connection),
) -> TaskCreated:
    """Do not run inference or talk to Kafka inside this HTTP handler."""
    try:
        async with conn.transaction():
            exists = await conn.fetchval('SELECT EXISTS(SELECT 1 FROM items WHERE id = $1)', data.item_id)
            if not exists:
                raise HTTPException(status_code=404, detail='Item not found')
            repository = ModerationRepository(conn)
            task_id = await repository.create_task(data.item_id)
            await repository.create_event(
                uuid4(), task_id, data.item_id, datetime.now(timezone.utc).isoformat()
            )
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception('Could not enqueue moderation for item %s', data.item_id)
        raise HTTPException(status_code=500, detail='Could not create moderation task') from exc
    return TaskCreated(task_id=task_id)


@router.get('/moderation_result/{task_id}', response_model=ModerationResult,
            responses=ERRORS)
async def moderation_result(
    task_id: int = Path(ge=0, le=2_147_483_647),
    conn: asyncpg.Connection = Depends(get_db_connection),
) -> ModerationResult:
    try:
        row = await ModerationRepository(conn).get_task(task_id)
    except Exception as exc:
        logger.exception('Could not fetch moderation task %s', task_id)
        raise HTTPException(status_code=500, detail='Could not fetch moderation task') from exc
    if row is None:
        raise HTTPException(status_code=404, detail='Task not found')
    return ModerationResult(**dict(row))
