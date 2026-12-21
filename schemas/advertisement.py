from pydantic import BaseModel, ConfigDict, Field


class Advertisement(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    seller_id: int = Field(gt=0)
    is_verified_seller: bool
    item_id: int = Field(gt=0)
    name: str = Field(min_length=1)
    description: str
    category: int
    images_qty: int = Field(ge=0)