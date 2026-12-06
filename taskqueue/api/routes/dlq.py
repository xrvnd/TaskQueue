from typing import Annotated

from fastapi import APIRouter, Query

from taskqueue.api.deps import DbDep, TenantId
from taskqueue.api.errors import ApiError
from taskqueue.domain.enums import JobStatus
from taskqueue.domain.schemas import JobOut, JobPage
from taskqueue.services import dlq, jobs

router = APIRouter(prefix="/dlq", tags=["dlq"])


@router.get("", response_model=JobPage)
async def list_dead(
    db: DbDep,
    tenant_id: TenantId,
    cursor: str | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> JobPage:
    page = await jobs.list_jobs(db, tenant_id, JobStatus.DEAD, None, cursor, limit)
    if page is None:
        raise ApiError(422, "validation_error", "malformed cursor")
    return page


@router.post("/{job_id}/replay", response_model=JobOut)
async def replay(job_id: str, db: DbDep, tenant_id: TenantId) -> JobOut:
    outcome, job = await dlq.replay(db, tenant_id, job_id)
    if outcome == dlq.ReplayOutcome.NOT_FOUND or job is None:
        raise ApiError(404, "not_found", "job not found")
    if outcome == dlq.ReplayOutcome.NOT_DEAD:
        raise ApiError(409, "conflict", f"job is {job.status}, not dead")
    return job
