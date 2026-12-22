import json
import logging
import math
from typing import Any
from uuid import uuid4

from clients.redis import create_client
from observability.metrics import CACHE_REQUESTS
from settings import CACHE_PREFIX, MODEL_QUEUE_TIMEOUT_S, MODEL_TIMEOUT_S, REDIS_URL
from storages.invalidations import CacheInvalidations, CacheUnavailableError, defer_delete

logger = logging.getLogger(__name__)
CACHE_TTL = 300
# Токен нужен с начала чтения до конца расчета. Запас на получение данных из БД.
FILL_TTL = math.ceil(MODEL_TIMEOUT_S + MODEL_QUEUE_TIMEOUT_S) + 1

# Проверка токена и запись должны пройти одной командой, без DEL между ними.
SAVE_IF_CURRENT = """
if redis.call('GET', KEYS[2]) ~= ARGV[1] then
    return 0
end
redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
redis.call('DEL', KEYS[2])
return 1
"""

RELEASE_IF_CURRENT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


async def invalidate(conn, cache, *keys):
    if not keys:
        return
    try:
        await cache.delete(*keys)
    except CacheUnavailableError:
        # Не откатываем изменение из-за недоступного Redis.
        await defer_delete(conn, cache.prefix, keys)


class PredictionCache:
    def __init__(self, url: str = REDIS_URL, prefix: str = CACHE_PREFIX, client=None, *, database_url=None):
        self.url = url
        self.prefix = prefix
        self._client = client
        self.invalidations = CacheInvalidations(database_url, prefix) if database_url else None

    def _get_client(self):
        if self._client is None:
            self._client = create_client(self.url)
        return self._client

    def key(self, key: str) -> str:
        return f"{self.prefix}:{key}"

    async def _call(self, method: str, *args, **kwargs):
        try:
            return await getattr(self._get_client(), method)(*args, **kwargs)
        except Exception as error:
            # PING относится к readiness. Остальные ошибки считаем один раз за команду.
            if self.invalidations is not None and method in ("get", "delete"):
                self.invalidations.pending = True
            if method != "ping":
                CACHE_REQUESTS.labels("error").inc()
                logger.warning("Redis %s failed: %s", method, error)
            raise CacheUnavailableError(str(error)) from error

    async def get(self, key: str) -> Any:
        queue = self.invalidations
        revision = queue.revision if queue else None
        value = await self._call("get", self.key(key))
        if queue and queue.needs_check():
            if not await queue.recover(self.delete):
                raise CacheUnavailableError("Pending cache invalidations")
        # Если за время GET мы или соседний запрос очистили кэш, перечитываем ключ.
        if queue and value is not None and queue.revision != revision:
            revision = queue.revision
            value = await self._call("get", self.key(key))
            if queue.needs_check() or queue.revision != revision:
                raise CacheUnavailableError("Cache changed during read")
        if value is None:
            return None
        try:
            return json.loads(value)
        except (ValueError, TypeError):
            return None

    async def begin_fill(self, key: str) -> str | None:
        token = uuid4().hex
        acquired = await self._call("set", self.key(f"fill:{key}"), token, ex=FILL_TTL, nx=True)
        return token if acquired else None

    async def release_fill(self, key: str, token: str) -> None:
        # После инвалидации или истечения TTL у ключа уже может быть другой владелец.
        await self._call("eval", RELEASE_IF_CURRENT, 1, self.key(f"fill:{key}"), token)

    async def set(self, key: str, value: Any, *, token: str | None = None) -> bool:
        if token is None:
            await self._call("set", self.key(key), json.dumps(value), ex=CACHE_TTL)
            return True
        saved = await self._call(
            "eval", SAVE_IF_CURRENT, 2, self.key(key), self.key(f"fill:{key}"),
            token, json.dumps(value), CACHE_TTL,
        )
        return bool(saved)

    async def delete(self, *keys: str) -> None:
        if keys:
            # Отменяем и запись, начатую до изменения данных в PostgreSQL.
            values = [self.key(k) for k in keys]
            tokens = [self.key(f"fill:{k}") for k in keys]
            await self._call("delete", *values, *tokens)

    async def ping(self) -> bool:
        return await self._call("ping")

    async def close(self) -> None:
        if self.invalidations is not None:
            await self.invalidations.close()
        if self._client is not None:
            await self._client.aclose()
            self._client = None
