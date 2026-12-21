import re
from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path, Query, Request, status
from pydantic import BeforeValidator

from domain import PredictionData
from schemas.advertisement import Advertisement
from schemas.moderation import AsyncPredictRequest, AsyncPredictResponse, CloseResponse, ModerationResult
from services.audit import write_prediction
from services.moderation import ItemNotFoundError, ModerationService, TaskNotFoundError

router = APIRouter()


def get_moderation_service(request: Request) -> ModerationService:
    return request.app.state.moderation_service


def validate_single_item_id(request: Request) -> None:
    for key in request.query_params:
        if key != "item_id":
            raise HTTPException(
                status_code=400,
                detail=[{"type": "extra_forbidden", "loc": ["query", key], "msg": "Unexpected parameter"}],
            )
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


def validate_task_id(value: str | int) -> str | int:
    try:
        return validate_item_id(value)
    except ValueError:
        raise ValueError("task_id must be an integer") from None


@router.post(
    "/predict",
    responses={
        200: {"description": "true - нарушение найдено, false - нарушения нет"},
        400: {"description": "Некорректные входные данные"},
        500: {"description": "Внутренняя ошибка сервера"},
        503: {"description": "Временная недоступность сервиса"},
    },
)
async def predict(
    ad: Advertisement,
    background_tasks: BackgroundTasks,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    result = await service.predict_with_delay(PredictionData(**ad.model_dump()))
    background_tasks.add_task(write_prediction, ad.item_id, result, "/predict")
    return result


@router.get(
    "/simple_predict",
    dependencies=[Depends(validate_single_item_id)],
    responses={
        200: {"description": "true - нарушение найдено, false - нарушения нет"},
        400: {"description": "Некорректный идентификатор объявления"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Внутренняя ошибка сервера"},
        503: {"description": "Временная недоступность сервиса"},
    },
)
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, le=2**63 - 1), BeforeValidator(validate_item_id)],
    background_tasks: BackgroundTasks,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    try:
        result = await service.simple_predict(item_id)
    except ItemNotFoundError:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="Item not found") from None
    background_tasks.add_task(write_prediction, item_id, result, "/simple_predict")
    return result


@router.post(
    "/async_predict",
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        400: {"description": "Некорректный идентификатор объявления"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Внутренняя ошибка сервера"},
        503: {"description": "Временная недоступность сервиса"},
    },
)
async def async_predict(
    data: AsyncPredictRequest,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> AsyncPredictResponse:
    try:
        task_id = await service.async_predict(data.item_id)
    except ItemNotFoundError:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="Item not found") from None
    return AsyncPredictResponse(task_id=task_id)


@router.get(
    "/moderation_result/{task_id}",
    responses={
        400: {"description": "Некорректный идентификатор задачи"},
        404: {"description": "Задача не найдена"},
        500: {"description": "Внутренняя ошибка сервера"},
        503: {"description": "Временная недоступность сервиса"},
    },
)
async def moderation_result(
    task_id: Annotated[int, Path(gt=0, le=2**63 - 1), BeforeValidator(validate_task_id)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> ModerationResult:
    try:
        task = await service.moderation_result(task_id)
    except TaskNotFoundError:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="Task not found") from None
    return ModerationResult(**task)


@router.post(
    "/close",
    dependencies=[Depends(validate_single_item_id)],
    responses={
        400: {"description": "Некорректный идентификатор объявления"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Внутренняя ошибка сервера"},
        503: {"description": "Временная недоступность сервиса"},
    },
)
async def close(
    item_id: Annotated[int, Query(gt=0, le=2**63 - 1), BeforeValidator(validate_item_id)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> CloseResponse:
    try:
        await service.close(item_id)
    except ItemNotFoundError:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="Item not found") from None
    return CloseResponse(item_id=item_id)
