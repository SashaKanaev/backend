import os
from contextlib import asynccontextmanager

import asyncpg

from settings import DB_WAIT

URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@127.0.0.1:5435/hw")
pool = None


@asynccontextmanager
async def pool_lifetime():
    global pool
    pool = await asyncpg.create_pool(
        URL,
        min_size=0,
        max_size=int(os.getenv("DB_POOL_SIZE", "10")),
        timeout=DB_WAIT,
        command_timeout=5,
    )
    try:
        yield
    finally:
        await pool.close()
        pool = None


@asynccontextmanager
async def get_connection():
    if pool is not None:
        async with pool.acquire(timeout=DB_WAIT) as conn:
            yield conn
    else:
        conn = await asyncpg.connect(URL, timeout=2, command_timeout=5)
        try:
            yield conn
        finally:
            await conn.close()
