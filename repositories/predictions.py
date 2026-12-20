from observability.metrics import CACHE_REQUESTS
from repositories.items import ItemRepository
from repositories.moderation_tasks import ModerationTaskRepository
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

    async def _save_cached(self, key: str, value, token: str | None) -> None:
        if token is None:
            return
        try:
            await self.cache.set(key, value, token=token)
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

        async with self.connection_factory() as conn:
            ad = await ItemRepository(conn).get_for_prediction(item_id)
        token = None
        while ad is not None:
            result = await predict(ad)
            # Если объявление изменят после SELECT, удаление токена отменит запись.
            if token is None:
                token = await self._begin_fill(key)
            async with self.connection_factory() as conn:
                async with conn.transaction():
                    current = await ItemRepository(conn).get_for_prediction(item_id, for_share=True)
            if current == ad:
                await self._save_cached(key, result, token)
                return result
            ad = current
        return None

    async def get_task(self, task_id: int) -> dict | None:
        key = f"task:{task_id}"
        cached = await self._get_cached(key)
        if isinstance(cached, dict) and cached.get("task_id") == task_id:
            CACHE_REQUESTS.labels("hit").inc()
            return cached
        if cached is not CACHE_ERROR:
            CACHE_REQUESTS.labels("miss").inc()

        token = await self._begin_fill(key)
        async with self.connection_factory() as conn:
            async with conn.transaction():
                task = await ModerationTaskRepository(conn).get(task_id, for_share=True)
        if task is None:
            return None
        result = dict(task)
        await self._save_cached(key, result, token)
        return result
