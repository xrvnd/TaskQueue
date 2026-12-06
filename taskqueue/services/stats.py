from pymongo.read_concern import ReadConcern

from taskqueue.core.db import Db
from taskqueue.domain.enums import JobStatus
from taskqueue.domain.schemas import StatsOut


async def tenant_stats(db: Db, tenant_id: str) -> StatsOut:
    # One aggregation at snapshot read concern: every count comes from the same point in time,
    # so a job changing status mid-scan is neither double-counted nor missed.
    jobs = db.jobs.with_options(read_concern=ReadConcern("snapshot"))
    cursor = await jobs.aggregate(
        [
            {"$match": {"tenant_id": tenant_id}},
            {"$group": {"_id": "$status", "n": {"$sum": 1}}},
        ]
    )
    by_status = dict.fromkeys(JobStatus, 0)
    async for row in cursor:
        by_status[JobStatus(row["_id"])] = row["n"]
    return StatsOut(tenant_id=tenant_id, total=sum(by_status.values()), by_status=by_status)
