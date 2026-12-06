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
    # Ids of existing jobs of the same tenant (in a workflow, also keys of sibling jobs).
    depends_on: list[str] = Field(default_factory=list, max_length=500)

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
    depends_on: list[str] = Field(default_factory=list)
    parents_done: list[str] = Field(default_factory=list)
    canceled_by: str | None = None
    type: str
    payload: dict[str, Any]
    priority: int
    status: JobStatus
    run_at: datetime
    attempts: int
    max_attempts: int
    timeout_seconds: float
    fence: int
    worker_id: str | None = None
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


MAX_WORKFLOW_JOBS = 500


class WorkflowNode(JobCreate):
    key: str = Field(min_length=1, max_length=100)


class WorkflowCreate(BaseModel):
    jobs: list[WorkflowNode] = Field(min_length=1, max_length=MAX_WORKFLOW_JOBS)


class WorkflowOut(BaseModel):
    jobs: dict[str, JobOut]


class ScheduleCreate(BaseModel):
    cron: str = Field(description="Five-field cron expression, evaluated in UTC")
    job: JobCreate


class ScheduleOut(BaseModel):
    id: str
    tenant_id: str
    cron: str
    job: dict[str, Any]
    enabled: bool
    next_run_at: datetime
    created_at: datetime
