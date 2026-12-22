"""Cache-aside for synchronous predictions keyed by the current rule inputs."""

import logging

from observability.metrics import CACHE_REQUESTS_TOTAL
from repositories.redis_storage import RedisStorage
from schemas.predict import PredictionRequest

logger = logging.getLogger(__name__)


class CachedPredictionRepository:
    def __init__(self, cache: RedisStorage):
        self.cache = cache

    async def predict(self, request: PredictionRequest, run_prediction) -> bool:
        key = (request.item_id, request.is_verified_seller, request.images_qty)
        try:
            value = await self.cache.get_prediction(*key)
            if value is not None:
                CACHE_REQUESTS_TOTAL.labels(result="hit").inc()
                return value
            CACHE_REQUESTS_TOTAL.labels(result="miss").inc()
        except Exception:
            CACHE_REQUESTS_TOTAL.labels(result="error").inc()
            logger.warning("Prediction cache read failed", exc_info=True)

        result = await run_prediction()
        try:
            await self.cache.set_prediction(*key, result)
        except Exception:
            CACHE_REQUESTS_TOTAL.labels(result="error").inc()
            logger.warning("Prediction cache write failed", exc_info=True)
        return result
