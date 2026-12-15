import os
from contextlib import asynccontextmanager

import asyncpg
from redis.asyncio import Redis

from storages.prediction_cache import PredictionCache
from fastapi import FastAPI

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await asyncpg.create_pool(
        os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL),
        min_size=0,
        max_size=10,
        timeout=5,
        command_timeout=10,
    )
    redis = Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"), decode_responses=True, socket_timeout=5)
    app.state.prediction_cache = PredictionCache(redis)
    try:
        yield
    finally:
        await redis.aclose()
        await app.state.pool.close()
