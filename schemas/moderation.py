"""Request/response schemas for the asynchronous moderation API."""
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field


class AsyncPredictionRequest(BaseModel):
    model_config = ConfigDict(strict=True)
    item_id: int = Field(ge=0, le=2_147_483_647)


class TaskCreated(BaseModel):
    task_id: int
    status: Literal['pending'] = 'pending'


class ModerationResult(BaseModel):
    task_id: int
    status: Literal['pending', 'completed', 'failed']
    is_violation: bool | None
    error_message: str | None
