from fastapi import APIRouter

from taskqueue.api.deps import DbDep, TenantId
from taskqueue.api.errors import ApiError
from taskqueue.domain.schemas import WorkflowCreate, WorkflowOut
from taskqueue.services import dag
from taskqueue.services.jobs import to_out

router = APIRouter(prefix="/workflows", tags=["workflows"])


@router.post("", response_model=WorkflowOut, status_code=201)
async def create(body: WorkflowCreate, db: DbDep, tenant_id: TenantId) -> WorkflowOut:
    try:
        ids = await dag.create_workflow(db, tenant_id, body)
    except dag.WorkflowError as exc:
        raise ApiError(422, "validation_error", exc.message, exc.details) from exc
    docs = {d["_id"]: d async for d in db.jobs.find({"_id": {"$in": list(ids.values())}})}
    return WorkflowOut(jobs={key: to_out(docs[oid]) for key, oid in ids.items()})
