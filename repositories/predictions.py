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

    async def _save_cached(self, key: str, value, token: str | None) -> bool | None:
        if token is None:
            return
        try:
            return await self.cache.set(key, value, token=token)
        except CacheUnavailableError:
            # Ошибка уже учтена в PredictionCache, результат можно вернуть клиенту.
            return

    async def get_item(self, item_id: int, predict) -> bool | None:
        key = f"item:{item_id}"
        cached = await self._get_cached(key)
        if type(cached) is bool:
            CACHE_REQUESTS.labels("hit").inc()
            return cached
        if cached is not CACHE_ERROR:
            CACHE_REQUESTS.labels("miss").inc()

        # Инвалидация удаляет токен вместе с результатом. Если во время
        # расчета данные поменялись, перечитаем их один раз.
        for attempt in range(2):
            token = await self._begin_fill(key) if cached is not CACHE_ERROR else None
            async with self.connection_factory() as conn:
                ad = await ItemRepository(conn).get_for_prediction(item_id, for_share=True)
            if ad is None:
                return None
            result = await predict(ad)
            saved = await self._save_cached(key, result, token)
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

        token = await self._begin_fill(key) if cached is not CACHE_ERROR else None
        async with self.connection_factory() as conn:
            async with conn.transaction():
                task = await ModerationTaskRepository(conn).get(task_id, for_share=True)
        if task is None:
            return None
        result = dict(task)
        await self._save_cached(key, result, token)
        return result
