from __future__ import annotations

import random
from asyncio import sleep as model_sleep
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from typing import TYPE_CHECKING
from uuid import uuid4

from domain import PredictionData
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository
from repositories.moderation_tasks import ModerationTaskRepository
from repositories.outbox import OutboxRepository
from repositories.predictions import PredictionRepository
from settings import MODERATION_TOPIC
from storages.predictions import PredictionCache

if TYPE_CHECKING:
    from asyncpg import Connection


class ItemNotFoundError(Exception):
    pass


class TaskNotFoundError(Exception):
    pass


class ModerationService:
    def __init__(
        self,
        repository: ModerationRepository,
        connection_factory: Callable[[], AbstractAsyncContextManager[Connection]],
        cache: PredictionCache,
    ):
        self.repository = repository
        self._connection_factory = connection_factory
        self.cache = cache
        self.predictions = PredictionRepository(connection_factory, cache)

    def predict(self, ad: PredictionData) -> bool:
        if ad.is_verified_seller:
            return False

        min_images = self.repository.get_min_images_for_unverified_seller()
        return ad.images_qty < min_images

    async def predict_with_delay(self, ad: PredictionData) -> bool:
        await model_sleep(random.uniform(0.1, 6.0))
        return self.predict(ad)

    async def simple_predict(self, item_id: int) -> bool:
        result = await self.predictions.get_item(item_id, self.predict_with_delay)
        if result is None:
            raise ItemNotFoundError
        return result

    async def predict_item(self, conn: Connection, item_id: int) -> bool:
        ad = await ItemRepository(conn).get_for_prediction(item_id)
        if ad is None:
            raise ItemNotFoundError

        return await self.predict_with_delay(ad)

    async def async_predict(self, item_id: int) -> int:
        async with self._connection_factory() as conn:
            async with conn.transaction():
                # Проверяем объявление до создания задачи и держим блокировку до коммита.
                exists = await conn.fetchval(
                    "SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR KEY SHARE", item_id,
                )
                if exists is None:
                    raise ItemNotFoundError

                task = await ModerationTaskRepository(conn).create(item_id)
                event_id = uuid4()
                await OutboxRepository(conn).insert(
                    event_id, MODERATION_TOPIC, str(item_id),
                    {
                        "event_id": str(event_id),
                        "task_id": task["id"],
                        "item_id": item_id,
                        "created_at": task["created_at"].isoformat(),
                    },
                )
                return task["id"]

    async def moderation_result(self, task_id: int) -> dict:
        task = await self.predictions.get_task(task_id)
        if task is None:
            raise TaskNotFoundError
        return task

    async def close(self, item_id: int) -> None:
        async with self._connection_factory() as conn:
            async with conn.transaction():
                if not await ItemRepository(conn).close(item_id):
                    raise ItemNotFoundError
                task_ids = await ModerationTaskRepository(conn).delete_for_item(item_id)
                # Если Redis не ответит, откатим закрытие, а не оставим старый кэш.
                await self.cache.delete(f"item:{item_id}", *(f"task:{i}" for i in task_ids))
