from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

JsonId = Annotated[int, Field(strict=True, gt=0, le=2**63 - 1)]


class AsyncPredictRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    item_id: JsonId


class AsyncPredictResponse(BaseModel):
    task_id: int
    status: Literal["pending"] = "pending"


class ModerationResult(BaseModel):
    task_id: int
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None


class ModerationEvent(BaseModel):
    event_id: UUID
    task_id: JsonId
    item_id: JsonId
    created_at: AwareDatetime


class CloseResponse(BaseModel):
    item_id: int
    is_closed: bool = True
