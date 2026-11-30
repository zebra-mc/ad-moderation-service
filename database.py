from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from asyncpg import Connection, Pool


DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


class Database:
    def __init__(self, dsn: str):
        self._dsn = dsn
        self._pool: Pool | None = None
        self._pool_lock = asyncio.Lock()

    async def _get_pool(self) -> Pool:
        # Подключаемся только при первом запросе к БД, а не при запуске API.
        async with self._pool_lock:
            if self._pool is None:
                import asyncpg

                self._pool = await asyncpg.create_pool(
                    dsn=self._dsn,
                    min_size=1,
                    max_size=10,
                    timeout=5,
                    command_timeout=10,
                )
            return self._pool

    @asynccontextmanager
    async def get_connection(self) -> AsyncIterator[Connection]:
        pool = await self._get_pool()
        async with pool.acquire(timeout=5) as conn:
            yield conn

    async def close(self) -> None:
        # Вызывается при завершении lifespan, когда запросы уже обработаны.
        if self._pool is not None:
            try:
                await self._pool.close()
            finally:
                self._pool = None
