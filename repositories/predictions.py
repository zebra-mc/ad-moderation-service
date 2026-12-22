from contextlib import suppress

from pydantic import ValidationError

from observability.metrics import CACHE_REQUESTS
from repositories.items import ItemRepository
from repositories.moderation_tasks import ModerationTaskRepository
from schemas.moderation import ModerationResult
from storages.predictions import CacheUnavailableError, PredictionCache

CACHE_ERROR = object()


class PredictionRepository:
    def __init__(self, connection_factory, cache: PredictionCache):
        self.connection_factory = connection_factory
        self.cache = cache

    async def _get_cached(self, key: str):
        try:
            return await self.cache.get(key)
        except CacheUnavailableError:
            return CACHE_ERROR

    async def _begin_fill(self, key: str) -> str | None:
        try:
            return await self.cache.begin_fill(key)
        except CacheUnavailableError:
            return None

    async def _load_and_cache(self, key: str, load, *, use_cache: bool):
        token = await self._begin_fill(key) if use_cache else None
        if token is None:
            return await load(), None
        try:
            value = await load()
            if value is None:
                return None, None
            try:
                saved = await self.cache.set(key, value, token=token)
            except CacheUnavailableError:
                # Redis недоступен. Не повторяем запрос, у токена есть TTL.
                saved = None
            token = None
            return value, saved
        finally:
            if token is not None:
                with suppress(CacheUnavailableError):
                    await self.cache.release_fill(key, token)

    async def get_item(self, item_id: int, predict) -> bool | None:
        key = f"item:{item_id}"
        cached = await self._get_cached(key)
        if type(cached) is bool:
            CACHE_REQUESTS.labels("hit").inc()
            return cached
        if cached is not CACHE_ERROR:
            CACHE_REQUESTS.labels("miss").inc()

        async def load():
            async with self.connection_factory() as conn:
                ad = await ItemRepository(conn).get_for_prediction(item_id, for_share=True)
            return await predict(ad) if ad is not None else None

        # Если во время расчета данные поменялись, перечитаем их один раз.
        for attempt in range(2):
            result, saved = await self._load_and_cache(key, load, use_cache=cached is not CACHE_ERROR)
            if saved is not False or attempt == 1:
                return result

    async def get_task(self, task_id: int) -> dict | None:
        key = f"task:{task_id}"
        cached = await self._get_cached(key)
        if isinstance(cached, dict) and cached.get("task_id") == task_id:
            try:
                result = ModerationResult.model_validate(cached, strict=True)
            except ValidationError:
                pass  # Поврежденное значение заменим данными из БД.
            else:
                CACHE_REQUESTS.labels("hit").inc()
                return result.model_dump()
        if cached is not CACHE_ERROR:
            CACHE_REQUESTS.labels("miss").inc()

        async def load():
            async with self.connection_factory() as conn:
                async with conn.transaction():
                    task = await ModerationTaskRepository(conn).get(task_id, for_share=True)
            return dict(task) if task is not None else None

        result, _ = await self._load_and_cache(key, load, use_cache=cached is not CACHE_ERROR)
        return result
