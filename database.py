import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg


DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


@asynccontextmanager
async def get_connection() -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL))
    try:
        yield connection
    finally:
        await connection.close()
