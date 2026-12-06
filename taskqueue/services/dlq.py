from enum import StrEnum

from pymongo import ReturnDocument

from taskqueue.core.db import Db
from taskqueue.domain.enums import JobStatus
from taskqueue.domain.schemas import JobOut
from taskqueue.services.jobs import parse_id, to_out


class ReplayOutcome(StrEnum):
    REPLAYED = "replayed"
    NOT_DEAD = "not_dead"
    NOT_FOUND = "not_found"


async def replay(db: Db, tenant_id: str, raw_id: str) -> tuple[ReplayOutcome, JobOut | None]:
    oid = parse_id(raw_id)
    if oid is None:
        return ReplayOutcome.NOT_FOUND, None
    # Compare-and-set on status "dead": of any number of concurrent replays exactly one matches.
    # Attempts restart; fence and error history are kept, so the next claim takes fence + 1 and
    # any write from a pre-death zombie stays rejected.
    doc = await db.jobs.find_one_and_update(
        {"_id": oid, "tenant_id": tenant_id, "status": JobStatus.DEAD},
        [
            {
                "$set": {
                    "status": JobStatus.PENDING,
                    "q": "ready",
                    "attempts": 0,
                    "available_at": "$$NOW",
                    "lease_until": None,
                    "cancel_requested": False,
                    # The dead state is superseded, so it must not be propagated anymore:
                    # hold children wait for this job's next outcome instead.
                    "propagated": True,
                    "updated_at": "$$NOW",
                }
            }
        ],
        return_document=ReturnDocument.AFTER,
    )
    if doc is not None:
        return ReplayOutcome.REPLAYED, to_out(doc)
    existing = await db.jobs.find_one({"_id": oid, "tenant_id": tenant_id})
    if existing is None:
        return ReplayOutcome.NOT_FOUND, None
    return ReplayOutcome.NOT_DEAD, to_out(existing)
