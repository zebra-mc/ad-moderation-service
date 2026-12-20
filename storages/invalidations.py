import asyncio
import logging

from settings import DB_CONNECT_TIMEOUT_S

logger = logging.getLogger(__name__)
CHANNEL = "moderation_cache_invalidations"
BATCH_SIZE = 100


class CacheUnavailableError(RuntimeError):
    pass


async def defer_delete(conn, prefix, keys):
    # Запись и уведомление станут видны только после коммита изменения данных.
    await conn.execute(
        "INSERT INTO cache_invalidations (prefix, keys) VALUES ($1, $2::text[])",
        prefix, list(keys),
    )
    await conn.execute("SELECT pg_notify($1, $2)", CHANNEL, prefix)


class CacheInvalidations:
    """API слушает PostgreSQL, чтобы узнавать и о сбоях DEL в других процессах."""

    def __init__(self, dsn, prefix):
        self.dsn = dsn
        self.prefix = prefix
        self.conn = None
        self.lock = asyncio.Lock()
        self.pending = True
        self.revision = 0

    def _notify(self, conn, pid, channel, prefix):
        if prefix == self.prefix:
            self.pending = True

    def needs_check(self):
        return self.pending or self.conn is None or self.conn.is_closed() or self.lock.locked()

    async def recover(self, delete):
        # Если другой запрос уже чистит кэш, пока читаем данные из PostgreSQL.
        if self.lock.locked():
            return False
        async with self.lock:
            try:
                async with asyncio.timeout(DB_CONNECT_TIMEOUT_S):
                    if self.conn is None or self.conn.is_closed():
                        import asyncpg

                        self.conn = await asyncpg.connect(self.dsn, timeout=DB_CONNECT_TIMEOUT_S)
                        # Сначала LISTEN, потом проверка пропущенных за время простоя записей.
                        await self.conn.add_listener(CHANNEL, self._notify)
                    self.pending = False
                    rows = await self.conn.fetch(
                        "SELECT id, keys FROM cache_invalidations WHERE prefix = $1 ORDER BY id LIMIT $2",
                        self.prefix, BATCH_SIZE,
                    )
                    if rows:
                        await delete(*(key for row in rows for key in row["keys"]))
                        # Новые записи для тех же ключей здесь не удаляются.
                        await self.conn.execute(
                            "DELETE FROM cache_invalidations WHERE id = ANY($1::bigint[])",
                            [row["id"] for row in rows],
                        )
                    if len(rows) == BATCH_SIZE:
                        self.pending = True
                    self.revision += 1
                    return not self.pending
            except CacheUnavailableError:
                # Ошибка DEL уже попала в лог и счетчик Redis.
                self.pending = True
                return False
            except asyncio.CancelledError:
                self.pending = True
                await self.close()
                raise
            except Exception:
                self.pending = True
                logger.warning("Cache invalidation check failed", exc_info=True)
                await self.close()
                return False

    async def close(self):
        if self.conn is not None:
            self.conn.terminate()
            self.conn = None
