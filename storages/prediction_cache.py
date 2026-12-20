import hashlib
import json
import logging
from contextlib import asynccontextmanager

from fastapi import Request
from redis.asyncio import Redis
from redis.exceptions import RedisError

from metrics import cache_requests
from settings import settings

logger = logging.getLogger(__name__)
CACHE_TTL_SECONDS = 3600


class PredictionCache:
    def __init__(self, redis: Redis):
        self.redis = redis

    @staticmethod
    def key(task_id: int) -> str:
        return f'moderation:result:{task_id}'

    async def _get(self, key):
        try:
            value = await self.redis.get(key)
            result = json.loads(value) if value is not None else None
        except (RedisError, OSError, ValueError):
            logger.warning('Cache read failed', exc_info=True)
            cache_requests.labels('error').inc()
            return None
        cache_requests.labels('hit' if result is not None else 'miss').inc()
        return result

    async def _set(self, key, result):
        try:
            await self.redis.set(key, json.dumps(result), ex=CACHE_TTL_SECONDS)
        except (RedisError, OSError):
            logger.warning('Cache write failed', exc_info=True)
            cache_requests.labels('error').inc()

    async def get(self, task_id: int):
        return await self._get(self.key(task_id))

    async def set(self, task_id: int, result: dict):
        await self._set(self.key(task_id), result)

    async def delete(self, task_id: int):
        try:
            await self.redis.delete(self.key(task_id))
        except (RedisError, OSError):
            logger.warning('Cache invalidation failed', exc_info=True)
            cache_requests.labels('error').inc()

    @staticmethod
    def prediction_key(item):
        fingerprint = hashlib.sha256(item.model_dump_json().encode()).hexdigest()
        return f'moderation:prediction:{item.item_id}:{fingerprint}'

    async def get_prediction(self, item):
        if not settings.prediction_cache_enabled:
            return None
        return await self._get(self.prediction_key(item))

    async def set_prediction(self, item, result):
        if not settings.prediction_cache_enabled:
            return
        await self._set(self.prediction_key(item), result)

    @asynccontextmanager
    async def lock(self, task_id: int):
        lock = self.redis.lock(f'moderation:lock:{task_id}', timeout=5, blocking_timeout=.15)
        acquired = False
        try:
            acquired = await lock.acquire()
        except (RedisError, OSError):
            logger.warning('Cache lock unavailable', exc_info=True)
            cache_requests.labels('error').inc()
        try:
            yield
        finally:
            if acquired:
                try:
                    await lock.release()
                except (RedisError, OSError):
                    logger.warning('Cache lock release failed', exc_info=True)
                    cache_requests.labels('error').inc()


def get_prediction_cache(request: Request):
    return request.app.state.prediction_cache
