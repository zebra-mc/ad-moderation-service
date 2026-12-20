from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from time import perf_counter
from typing import TYPE_CHECKING

from observability.metrics import DB_ACQUIRE_DURATION, DB_IN_USE, DB_POOL_SIZE_LIMIT
from settings import DB_ACQUIRE_TIMEOUT_S, DB_CONNECT_TIMEOUT_S

if TYPE_CHECKING:
    from asyncpg import Connection, Pool


DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@127.0.0.1:5435/hw"


POOL_MAX_SIZE = 10
DB_POOL_SIZE_LIMIT.set(POOL_MAX_SIZE)


class DatabaseUnavailableError(OSError):
    pass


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
                    max_size=POOL_MAX_SIZE,
                    timeout=DB_CONNECT_TIMEOUT_S,
                    command_timeout=10,
                )
            return self._pool

    @asynccontextmanager
    async def get_connection(self) -> AsyncIterator[Connection]:
        acquired = False
        try:
            async with AsyncExitStack() as stack:
                started = perf_counter()
                try:
                    async with asyncio.timeout(DB_CONNECT_TIMEOUT_S):
                        pool = await self._get_pool()
                        conn = await stack.enter_async_context(pool.acquire(timeout=DB_ACQUIRE_TIMEOUT_S))
                except (TimeoutError, OSError) as error:
                    raise DatabaseUnavailableError(str(error) or "Database connection timeout") from error
                except Exception as error:
                    sqlstate = getattr(error, "sqlstate", "") or ""
                    if sqlstate.startswith(("08", "53")) or sqlstate in {"57P01", "57P02", "57P03"}:
                        raise DatabaseUnavailableError(str(error)) from error
                    raise
                finally:
                    DB_ACQUIRE_DURATION.observe(perf_counter() - started)
                DB_IN_USE.inc()
                acquired = True
                yield conn
        finally:
            # AsyncExitStack сначала возвращает соединение в пул.
            if acquired:
                DB_IN_USE.dec()

    async def close(self) -> None:
        # Вызывается при завершении lifespan, когда запросы уже обработаны.
        if self._pool is not None:
            try:
                await self._pool.close()
            finally:
                self._pool = None
