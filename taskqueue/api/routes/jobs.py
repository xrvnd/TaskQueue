from typing import Annotated

from fastapi import APIRouter, Header, Query, Response

from taskqueue.api.deps import DbDep, TenantId
from taskqueue.api.errors import ApiError
from taskqueue.domain.enums import JobStatus
from taskqueue.domain.schemas import JobCreate, JobOut, JobPage
from taskqueue.services import jobs
from taskqueue.services.dag import WorkflowError

router = APIRouter(prefix="/jobs", tags=["jobs"])


@router.post("", response_model=JobOut, status_code=201)
async def create(
    body: JobCreate,
    response: Response,
    db: DbDep,
    tenant_id: TenantId,
    idempotency_key: Annotated[str | None, Header(max_length=200)] = None,
) -> JobOut:
    try:
        job, created = await jobs.create_job(db, tenant_id, body, idempotency_key)
    except WorkflowError as exc:
        raise ApiError(422, "validation_error", exc.message, exc.details) from exc
    if not created:
        response.status_code = 200
    return job


@router.get("/{job_id}", response_model=JobOut)
async def get(job_id: str, db: DbDep, tenant_id: TenantId) -> JobOut:
    job = await jobs.get_job(db, tenant_id, job_id)
    if job is None:
        raise ApiError(404, "not_found", "job not found")
    return job


@router.get("", response_model=JobPage)
async def list_(
    db: DbDep,
    tenant_id: TenantId,
    status: JobStatus | None = None,
    type: str | None = None,
    cursor: str | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> JobPage:
    page = await jobs.list_jobs(db, tenant_id, status, type, cursor, limit)
    if page is None:
        raise ApiError(422, "validation_error", "malformed cursor")
    return page


@router.post(
    "/{job_id}/cancel",
    response_model=JobOut,
    responses={202: {"description": "Running: cancel requested, the worker will stop it"}},
)
async def cancel(job_id: str, response: Response, db: DbDep, tenant_id: TenantId) -> JobOut:
    outcome, job = await jobs.cancel_job(db, tenant_id, job_id)
    if outcome == jobs.CancelOutcome.NOT_FOUND or job is None:
        raise ApiError(404, "not_found", "job not found")
    if outcome == jobs.CancelOutcome.TERMINAL:
        raise ApiError(409, "conflict", f"job already {job.status}")
    if outcome == jobs.CancelOutcome.REQUESTED:
        response.status_code = 202
    return job
