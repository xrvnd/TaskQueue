from fastapi import APIRouter

from taskqueue.api.deps import DbDep, TenantId
from taskqueue.domain.schemas import StatsOut
from taskqueue.services.stats import tenant_stats

router = APIRouter(tags=["stats"])


@router.get("/stats", response_model=StatsOut)
async def stats(db: DbDep, tenant_id: TenantId) -> StatsOut:
    return await tenant_stats(db, tenant_id)
