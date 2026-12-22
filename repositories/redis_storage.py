import json
from typing import NamedTuple

from redis.asyncio import Redis


class ModerationCacheLookup(NamedTuple):
    result: dict | None
    run_id: str | None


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
        return (await self.lookup(task_id)).result

    async def lookup(self, task_id: int) -> ModerationCacheLookup:
        # Read the process identity and value in one Redis transaction. AOF
        # can restore values written before a failed /close invalidation.
        async with self.client.pipeline(transaction=True) as pipeline:
            pipeline.info("server")
            pipeline.get(self._key(task_id))
            info, value = await pipeline.execute()

        run_id = info.get("run_id")
        if not run_id or value is None:
            return ModerationCacheLookup(None, run_id)

        entry = json.loads(value)
        if not isinstance(entry, dict) or entry.get("run_id") != run_id:
            return ModerationCacheLookup(None, run_id)
        return ModerationCacheLookup(entry.get("result"), run_id)

    async def set(
        self,
        task_id: int,
        result: dict,
        ttl: int = DEFAULT_TTL,
        *,
        run_id: str | None = None,
    ) -> None:
        if run_id is None:
            run_id = (await self.client.info("server")).get("run_id")
        if run_id:
            await self.client.set(
                self._key(task_id), json.dumps({"run_id": run_id, "result": result}), ex=ttl,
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
