from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from asyncpg import Connection


DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


@asynccontextmanager
async def get_connection() -> AsyncIterator[Connection]:
    import asyncpg

    conn = await asyncpg.connect(
        os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL),
        timeout=5,
        command_timeout=10,
    )
    try:
        yield conn
    finally:
        await conn.close()
