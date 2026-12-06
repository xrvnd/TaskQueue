from datetime import datetime, timedelta
from typing import Any

from bson import ObjectId
from bson.errors import InvalidId
from pymongo.errors import DuplicateKeyError

from taskqueue.core.clock import db_now
from taskqueue.core.db import Db
from taskqueue.domain.enums import JobStatus
from taskqueue.domain.schemas import JobCreate, JobOut, JobPage


def to_out(doc: dict[str, Any]) -> JobOut:
    return JobOut(
        id=str(doc["_id"]),
        **{k: doc[k] for k in JobOut.model_fields if k != "id" and k in doc},
    )


def parse_id(raw: str) -> ObjectId | None:
    try:
        return ObjectId(raw)
    except InvalidId:
        return None


async def create_job(
    db: Db, tenant_id: str, body: JobCreate, idempotency_key: str | None
) -> tuple[JobOut, bool]:
    """Returns (job, created). The unique idempotency index makes concurrent replays converge."""
    now = await db_now(db)
    run_at: datetime = body.run_at or now + timedelta(seconds=body.delay_seconds or 0)
    doc: dict[str, Any] = {
        "tenant_id": tenant_id,
        "type": body.type,
        "payload": body.payload,
        "priority": body.priority,
        "status": JobStatus.PENDING,
        "q": "ready",
        "run_at": run_at,
        "available_at": run_at,
        "lease_until": None,
        "worker_id": None,
        "fence": 0,
        "attempts": 0,
        "max_attempts": body.max_attempts,
        "timeout_seconds": body.timeout_seconds,
        "result": None,
        "error": None,
        "errors": [],
        "cancel_requested": False,
        "canceled_by": None,
        "depends_on": [],
        "parents_done": [],
        "on_parent_failure": body.on_parent_failure,
        "propagated": True,
        "created_at": now,
        "updated_at": now,
    }
    if idempotency_key:
        doc["idempotency_key"] = idempotency_key
    try:
        res = await db.jobs.insert_one(doc)
    except DuplicateKeyError:
        existing = await db.jobs.find_one(
            {"tenant_id": tenant_id, "idempotency_key": idempotency_key}
        )
        assert existing is not None
        return to_out(existing), False
    doc["_id"] = res.inserted_id
    return to_out(doc), True


async def get_job(db: Db, tenant_id: str, raw_id: str) -> JobOut | None:
    oid = parse_id(raw_id)
    if oid is None:
        return None
    doc = await db.jobs.find_one({"_id": oid, "tenant_id": tenant_id})
    return to_out(doc) if doc else None


async def list_jobs(
    db: Db,
    tenant_id: str,
    status: JobStatus | None,
    job_type: str | None,
    cursor: str | None,
    limit: int,
) -> JobPage | None:
    """Returns None when the cursor is malformed."""
    query: dict[str, Any] = {"tenant_id": tenant_id}
    if status:
        query["status"] = status
    if job_type:
        query["type"] = job_type
    if cursor:
        oid = parse_id(cursor)
        if oid is None:
            return None
        query["_id"] = {"$lt": oid}
    docs = await db.jobs.find(query).sort("_id", -1).limit(limit + 1).to_list(limit + 1)
    page = docs[:limit]
    next_cursor = str(page[-1]["_id"]) if len(docs) > limit else None
    return JobPage(items=[to_out(d) for d in page], next_cursor=next_cursor)
