from fastapi import APIRouter
from pymongo.errors import PyMongoError

from taskqueue.api.deps import DbDep
from taskqueue.api.errors import ApiError
from taskqueue.domain.schemas import HealthOut

router = APIRouter(tags=["health"])


@router.get("/health", response_model=HealthOut)
async def health(db: DbDep) -> HealthOut:
    try:
        await db.command("ping")
    except PyMongoError as exc:
        raise ApiError(503, "unavailable", "database unreachable") from exc
    return HealthOut(status="ok")
