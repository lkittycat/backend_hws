import os
from contextlib import asynccontextmanager

import asyncpg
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
    try:
        yield
    finally:
        await app.state.pool.close()
