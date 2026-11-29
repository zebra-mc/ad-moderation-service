from database import get_connection
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository
from schemas.advertisement import Advertisement


class ItemNotFoundError(Exception):
    pass


class ModerationService:
    def __init__(self, repository: ModerationRepository):
        self.repository = repository

    def predict(self, ad: Advertisement) -> bool:
        if ad.is_verified_seller:
            return False

        min_images = self.repository.get_min_images_for_unverified_seller()
        return ad.images_qty < min_images

    async def simple_predict(self, item_id: int) -> bool:
        async with get_connection() as conn:
            ad = await ItemRepository(conn).get_for_prediction(item_id)

        if ad is None:
            raise ItemNotFoundError

        return self.predict(ad)
