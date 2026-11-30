import re
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BeforeValidator

from domain import PredictionData
from schemas.advertisement import Advertisement
from services.moderation import ItemNotFoundError, ModerationService

router = APIRouter()


def get_moderation_service(request: Request) -> ModerationService:
    return request.app.state.moderation_service


def validate_single_item_id(request: Request) -> None:
    if len(request.query_params.getlist("item_id")) > 1:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=[{
                "type": "value_error",
                "loc": ["query", "item_id"],
                "msg": "item_id must be provided only once",
            }],
        )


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
    return service.predict(PredictionData(**ad.model_dump()))


@router.get(
    "/simple_predict",
    dependencies=[Depends(validate_single_item_id)],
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
