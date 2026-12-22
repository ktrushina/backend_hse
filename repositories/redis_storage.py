import json

from redis.asyncio import Redis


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

    @staticmethod
    def _prediction_key(item_id: int, verified: bool, images_qty: int) -> str:
        return f"moderation:prediction:v1:{item_id}:{int(verified)}:{images_qty}"

    async def get_prediction(self, item_id: int, verified: bool, images_qty: int) -> bool | None:
        value = await self.client.get(self._prediction_key(item_id, verified, images_qty))
        return value == b"1" if value in (b"0", b"1") else None

    async def set_prediction(
        self, item_id: int, verified: bool, images_qty: int, result: bool,
    ) -> None:
        await self.client.set(
            self._prediction_key(item_id, verified, images_qty), int(result), ex=self.DEFAULT_TTL,
        )
