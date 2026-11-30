from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class PredictionData:
    """Внутренние данные для модерации, независимые от HTTP и PostgreSQL."""

    seller_id: int
    is_verified_seller: bool
    item_id: int
    name: str
    description: str
    category: int
    images_qty: int
