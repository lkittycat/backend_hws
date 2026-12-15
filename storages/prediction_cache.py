import json
from contextlib import asynccontextmanager

from redis.asyncio import Redis

# Completed results rarely change; one hour limits memory use and bounds recovery
# from unexpected missed invalidations. Closing an item invalidates immediately.
CACHE_TTL_SECONDS = 3600


class PredictionCache:
    def __init__(self, redis: Redis):
        self.redis = redis

    @staticmethod
    def key(task_id: int) -> str:
        return f'moderation:result:{task_id}'

    async def get(self, task_id: int):
        value = await self.redis.get(self.key(task_id))
        return json.loads(value) if value is not None else None

    async def set(self, task_id: int, result: dict):
        await self.redis.set(self.key(task_id), json.dumps(result), ex=CACHE_TTL_SECONDS)

    async def delete(self, task_id: int):
        await self.redis.delete(self.key(task_id))

    @asynccontextmanager
    async def lock(self, task_id: int):
        # The lock covers cache misses as well as invalidation, so an old database
        # read cannot repopulate the cache after a close.
        async with self.redis.lock(f'moderation:lock:{task_id}', timeout=60, blocking_timeout=10):
            yield
