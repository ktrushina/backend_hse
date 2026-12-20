
import json
import os

from redis.asyncio import Redis
from redis.backoff import NoBackoff
from redis.asyncio.retry import Retry


def redis_client() -> Redis:
    return Redis.from_url(
        os.getenv("REDIS_URL", "redis://localhost:6379/0"),
        socket_connect_timeout=0.15,
        socket_timeout=0.15,
        retry=Retry(NoBackoff(), 0),
    )


class RedisStorage:
    # Готовые результаты храним 1 час: они редко меняются,
    # а TTL ограничивает расход памяти и время жизни устаревших данных
    DEFAULT_TTL = 3600

    def __init__(self, client: Redis):
        self.client = client

    @staticmethod
    def _key(task_id: int) -> str:
        return f"moderation:result:{task_id}"

    async def get(self, task_id: int) -> dict | None:
        value = await self.client.get(self._key(task_id))
        if value is None:
            return None
        return json.loads(value)

    async def set(
        self,
        task_id: int,
        result: dict,
        ttl: int = DEFAULT_TTL,
    ) -> None:
        await self.client.set(
            self._key(task_id),
            json.dumps(result),
            ex=ttl,
        )

    async def delete(self, task_id: int) -> None:
        await self.client.delete(self._key(task_id))
