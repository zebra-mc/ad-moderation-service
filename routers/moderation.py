import re
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BeforeValidator

from repositories.moderation import ModerationRepository
from schemas.advertisement import Advertisement
from services.moderation import ItemNotFoundError, ModerationService

router = APIRouter()

service = ModerationService(ModerationRepository())


def get_moderation_service() -> ModerationService:
    return service


def validate_item_id(value: str | int) -> str | int:
    if isinstance(value, str) and not re.fullmatch(r"-?[0-9]+", value):
        raise ValueError("item_id must be an integer")
    return value


@router.post(
    "/predict",
    responses={
        200: {"description": "true - нарушение найдено, false - нарушения нет"},
        400: {"description": "Некорректные входные данные"},
        500: {"description": "Внутренняя ошибка сервера"},
    },
)
def predict(
    ad: Advertisement,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    return service.predict(ad)


@router.get(
    "/simple_predict",
    responses={
        200: {"description": "true - нарушение найдено, false - нарушения нет"},
        400: {"description": "Некорректный идентификатор объявления"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Внутренняя ошибка сервера"},
    },
)
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, le=2**63 - 1), BeforeValidator(validate_item_id)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    try:
        return await service.simple_predict(item_id)
    except ItemNotFoundError:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="Item not found") from None
