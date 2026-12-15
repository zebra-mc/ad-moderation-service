import json
from typing import Any

from settings import CACHE_PREFIX, REDIS_URL

# Пять минут достаточно для повторных запросов и ограничивает время жизни
# редко используемых записей. При изменении данных ключ удаляем сразу.
CACHE_TTL = 300


class CacheUnavailableError(RuntimeError):
    pass


class PredictionCache:
    def __init__(self, url: str = REDIS_URL, prefix: str = CACHE_PREFIX, client=None):
        self.url = url
        self.prefix = prefix
        self._client = client

    def _get_client(self):
        if self._client is None:
            from redis.asyncio import Redis

            self._client = Redis.from_url(
                self.url, decode_responses=True,
                socket_connect_timeout=0.15, socket_timeout=0.15,
            )
        return self._client

    def key(self, key: str) -> str:
        return f"{self.prefix}:{key}"

    async def _call(self, method: str, *args, **kwargs):
        try:
            return await getattr(self._get_client(), method)(*args, **kwargs)
        except Exception as error:
            raise CacheUnavailableError(str(error)) from error

    async def get(self, key: str) -> Any:
        value = await self._call("get", self.key(key))
        if value is None:
            return None
        try:
            return json.loads(value)
        except (ValueError, TypeError):
            return None

    async def set(self, key: str, value: Any) -> None:
        await self._call("set", self.key(key), json.dumps(value), ex=CACHE_TTL)

    async def delete(self, *keys: str) -> None:
        if keys:
            await self._call("delete", *(self.key(key) for key in keys))

    async def ping(self) -> bool:
        return await self._call("ping")

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
