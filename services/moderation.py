from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from typing import TYPE_CHECKING

from domain import PredictionData
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository

if TYPE_CHECKING:
    from asyncpg import Connection


class ItemNotFoundError(Exception):
    pass


class ModerationService:
    def __init__(
        self,
        repository: ModerationRepository,
        connection_factory: Callable[[], AbstractAsyncContextManager[Connection]],
    ):
        self.repository = repository
        self._connection_factory = connection_factory

    def predict(self, ad: PredictionData) -> bool:
        if ad.is_verified_seller:
            return False

        min_images = self.repository.get_min_images_for_unverified_seller()
        return ad.images_qty < min_images

    async def simple_predict(self, item_id: int) -> bool:
        async with self._connection_factory() as conn:
            ad = await ItemRepository(conn).get_for_prediction(item_id)

        if ad is None:
            raise ItemNotFoundError

        return self.predict(ad)
