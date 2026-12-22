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


POOL_MAX_SIZE = 10
DB_POOL_SIZE_LIMIT.set(POOL_MAX_SIZE)


class DatabaseUnavailableError(OSError):
    pass


async def open_listener(dsn: str) -> Connection:
    import asyncpg

    return await asyncpg.connect(dsn, timeout=DB_CONNECT_TIMEOUT_S)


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
                DB_IN_USE.set_function(self._connections_in_use)
            return self._pool

    def _connections_in_use(self) -> int:
        # После release пул может сразу отдать соединение другой задаче.
        pool = self._pool
        return pool.get_size() - pool.get_idle_size() if pool is not None else 0

    async def _acquire(self, stack: AsyncExitStack) -> Connection:
        started = perf_counter()
        try:
            async with asyncio.timeout(DB_CONNECT_TIMEOUT_S):
                pool = await self._get_pool()
                return await stack.enter_async_context(pool.acquire(timeout=DB_ACQUIRE_TIMEOUT_S))
        except OSError as error:
            raise DatabaseUnavailableError(str(error) or "Database connection timeout") from error
        finally:
            DB_ACQUIRE_DURATION.observe(perf_counter() - started)

    @asynccontextmanager
    async def get_connection(self) -> AsyncIterator[Connection]:
        try:
            async with AsyncExitStack() as stack:
                conn = await self._acquire(stack)
                yield conn
        except Exception as error:
            sqlstate = getattr(error, "sqlstate", "") or ""
            if (
                isinstance(error, (TimeoutError, ConnectionError))
                or sqlstate.startswith(("08", "53"))
                or sqlstate in {"57014", "57P01", "57P02", "57P03"}
            ):
                raise DatabaseUnavailableError(str(error) or "Database unavailable") from error
            raise

    async def close(self) -> None:
        # Вызывается при завершении lifespan, когда запросы уже обработаны.
        if self._pool is not None:
            try:
                await self._pool.close()
            finally:
                self._pool = None
