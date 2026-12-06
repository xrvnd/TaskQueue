import json
from datetime import datetime
from typing import Any, Self

from pydantic import BaseModel, Field, field_validator, model_validator

from taskqueue.domain.enums import FailurePolicy, JobStatus

MAX_PAYLOAD_BYTES = 64 * 1024


class JobCreate(BaseModel):
    type: str = Field(min_length=1, max_length=100)
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=0, ge=0, le=9)
    max_attempts: int = Field(default=3, ge=1, le=10)
    timeout_seconds: float = Field(default=300, gt=0, le=3600)
    run_at: datetime | None = None
    delay_seconds: float | None = Field(default=None, ge=0)
    on_parent_failure: FailurePolicy = FailurePolicy.CANCEL

    @field_validator("payload")
    @classmethod
    def payload_size(cls, v: dict[str, Any]) -> dict[str, Any]:
        if len(json.dumps(v).encode()) > MAX_PAYLOAD_BYTES:
            raise ValueError("payload exceeds 64 KB")
        return v

    @model_validator(mode="after")
    def run_at_xor_delay(self) -> Self:
        if self.run_at is not None and self.delay_seconds is not None:
            raise ValueError("run_at and delay_seconds are mutually exclusive")
        return self


class JobOut(BaseModel):
    id: str
    tenant_id: str
    type: str
    payload: dict[str, Any]
    priority: int
    status: JobStatus
    run_at: datetime
    attempts: int
    max_attempts: int
    timeout_seconds: float
    fence: int
    result: Any = None
    errors: list[dict[str, Any]] = Field(default_factory=list)
    cancel_requested: bool
    on_parent_failure: FailurePolicy
    created_at: datetime
    updated_at: datetime


class JobPage(BaseModel):
    items: list[JobOut]
    next_cursor: str | None


class HealthOut(BaseModel):
    status: str


class StatsOut(BaseModel):
    tenant_id: str
    total: int
    by_status: dict[JobStatus, int]
