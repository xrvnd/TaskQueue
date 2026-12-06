from fastapi import APIRouter, Response

from taskqueue.api.deps import DbDep, TenantId
from taskqueue.api.errors import ApiError
from taskqueue.domain.schemas import ScheduleCreate, ScheduleOut
from taskqueue.services import schedules

router = APIRouter(prefix="/schedules", tags=["schedules"])


@router.post("", response_model=ScheduleOut, status_code=201)
async def create(body: ScheduleCreate, db: DbDep, tenant_id: TenantId) -> ScheduleOut:
    try:
        return await schedules.create_schedule(db, tenant_id, body)
    except schedules.InvalidSchedule as exc:
        raise ApiError(422, "validation_error", str(exc)) from exc


@router.get("", response_model=list[ScheduleOut])
async def list_(db: DbDep, tenant_id: TenantId) -> list[ScheduleOut]:
    return await schedules.list_schedules(db, tenant_id)


@router.delete("/{schedule_id}", status_code=204)
async def delete(schedule_id: str, db: DbDep, tenant_id: TenantId) -> Response:
    if not await schedules.delete_schedule(db, tenant_id, schedule_id):
        raise ApiError(404, "not_found", "schedule not found")
    return Response(status_code=204)
