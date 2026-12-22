"""Use current advertisement data to predict synchronously."""

import asyncio
from functools import partial

import config
from clients.postgres import ConnectionFactory
from repositories.cached_prediction import CachedPredictionRepository
from repositories.items import ItemRepository
from repositories.redis_storage import RedisStorage
from schemas.predict import PredictionRequest
from services.model_runner import run_model_prediction
from services.moderation import AdvertisementNotFound
from services.predict import PredictionService


async def predict_item(
    item_id: int,
    database: ConnectionFactory,
    redis,
    service: PredictionService,
    limiter: asyncio.Semaphore | None,
) -> bool:
    # Check current data before using the inference cache and release the
    # database connection before awaiting the model.
    async with database() as conn:
        row = await ItemRepository(conn).get_prediction_data(item_id)
    if row is None:
        raise AdvertisementNotFound

    request = PredictionRequest(**dict(row))
    run_prediction = partial(run_model_prediction, service, request, limiter=limiter)
    if config.MODEL_CACHE_ENABLED and redis is not None and config.MODEL_FAILURE_RATE == 0:
        return await CachedPredictionRepository(RedisStorage(redis)).predict(request, run_prediction)
    return await run_prediction()
