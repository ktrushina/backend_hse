"""Submit background moderation tasks and poll their current status."""
import logging
from datetime import datetime, timezone
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Path, Request

from observability.tracing import TRACE_ID
from repositories.database import db_connection
from repositories.moderation import ModerationRepository
from schemas.moderation import AsyncPredictionRequest, TaskCreated, ModerationResult

from repositories.cached_moderation import CachedModerationRepository
from repositories.redis_storage import RedisStorage, redis_client

router = APIRouter()
logger = logging.getLogger(__name__)
ERRORS = {400: {'description': 'Некорректный идентификатор'},
          404: {'description': 'Не найдено'},
          500: {'description': 'Ошибка сервиса'}}



@router.post(
    '/async_predict',
    response_model=TaskCreated,
    status_code=202,
    responses=ERRORS,
)
async def async_predict(
    data: AsyncPredictionRequest,
    request: Request,
) -> TaskCreated:
    """Do not run inference or talk to Kafka inside this HTTP handler."""
    try:
        async with db_connection(request) as conn, conn.transaction():
            item = await conn.fetchrow(
                """
                SELECT id, is_closed
                FROM items
                WHERE id = $1
                FOR UPDATE
                """,
                data.item_id,
            )

            if item is None:
                raise HTTPException(404, 'Item not found')

            if item['is_closed']:
                raise HTTPException(409, 'Item is closed')

            repository = ModerationRepository(conn)
            task_id = await repository.create_task(data.item_id)
            await repository.create_event(
                uuid4(),
                task_id,
                data.item_id,
                datetime.now(timezone.utc).isoformat(),
                trace_id=TRACE_ID.get(),
            )

    except HTTPException:
        raise
    except Exception as exc:
        logger.exception(
            'Could not enqueue moderation for item %s',
            data.item_id,
        )
        raise HTTPException(
            status_code=500,
            detail='Could not create moderation task',
        ) from exc

    logger.info("Enqueued moderation task %s for item %s", task_id, data.item_id)
    return TaskCreated(task_id=task_id)



@router.get(
    '/moderation_result/{task_id}',
    response_model=ModerationResult,
    responses=ERRORS,
)
async def moderation_result(
    request: Request,
    task_id: int = Path(ge=0, le=2_147_483_647),
) -> ModerationResult:

    shared_cache = getattr(request.app.state, "redis", None)
    client = shared_cache if shared_cache is not None else redis_client()
    try:
        repository = CachedModerationRepository(RedisStorage(client))
        row = await repository.get_task(task_id, connection=db_connection(request))
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Could not fetch moderation task %s", task_id)
        raise HTTPException(
            status_code=500,
            detail="Could not fetch moderation task",
        ) from exc

    finally:
        if shared_cache is None:
            await client.aclose()

    if row is None:
        raise HTTPException(status_code=404, detail="Task not found")

    return ModerationResult(**row)
