from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any

from bson import ObjectId
from bson.errors import InvalidId
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from taskqueue.core.clock import db_now
from taskqueue.core.db import Db
from taskqueue.domain.enums import TERMINAL, JobStatus
from taskqueue.domain.schemas import JobCreate, JobOut, JobPage, WorkflowCreate, WorkflowNode

_ID_FIELDS = {"id", "depends_on", "parents_done", "canceled_by"}


def to_out(doc: dict[str, Any]) -> JobOut:
    canceled_by = doc.get("canceled_by")
    return JobOut(
        id=str(doc["_id"]),
        depends_on=[str(p) for p in doc.get("depends_on", [])],
        parents_done=[str(p) for p in doc.get("parents_done", [])],
        canceled_by=str(canceled_by) if canceled_by else None,
        **{k: doc[k] for k in JobOut.model_fields if k not in _ID_FIELDS and k in doc},
    )


def parse_id(raw: str) -> ObjectId | None:
    try:
        return ObjectId(raw)
    except InvalidId:
        return None


def new_job_doc(tenant_id: str, body: JobCreate, now: datetime) -> dict[str, Any]:
    """A fresh pending job; `now` must be DB time (db_now), never the caller's clock."""
    run_at: datetime = body.run_at or now + timedelta(seconds=body.delay_seconds or 0)
    return {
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


async def create_job(
    db: Db, tenant_id: str, body: JobCreate, idempotency_key: str | None
) -> tuple[JobOut, bool]:
    """Returns (job, created). The unique idempotency index makes concurrent replays converge.

    A job with dependencies goes through the one-job workflow path (same transaction, parent
    touch and resolution semantics); dag.WorkflowError reports invalid parents.
    """
    if body.depends_on:
        return await _create_dependent(db, tenant_id, body, idempotency_key)
    doc = new_job_doc(tenant_id, body, await db_now(db))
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


async def _create_dependent(
    db: Db, tenant_id: str, body: JobCreate, idempotency_key: str | None
) -> tuple[JobOut, bool]:
    from taskqueue.services import dag  # dag builds on this module's job documents

    node = WorkflowNode(key="job", **body.model_dump())
    try:
        ids = await dag.create_workflow(db, tenant_id, WorkflowCreate(jobs=[node]), idempotency_key)
    except DuplicateKeyError:
        existing = await db.jobs.find_one(
            {"tenant_id": tenant_id, "idempotency_key": idempotency_key}
        )
        assert existing is not None
        return to_out(existing), False
    doc = await db.jobs.find_one({"_id": ids["job"]})
    assert doc is not None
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


class CancelOutcome(StrEnum):
    CANCELED = "canceled"
    REQUESTED = "requested"
    TERMINAL = "terminal"
    NOT_FOUND = "not_found"


async def cancel_job(db: Db, tenant_id: str, raw_id: str) -> tuple[CancelOutcome, JobOut | None]:
    oid = parse_id(raw_id)
    if oid is None:
        return CancelOutcome.NOT_FOUND, None
    # Each step is one conditional write; looping covers a job that changes state between them
    # (e.g. claimed after step 1 missed, or retried back to pending after step 2 missed).
    while True:
        doc = await db.jobs.find_one_and_update(
            {
                "_id": oid,
                "tenant_id": tenant_id,
                "status": {"$in": [JobStatus.PENDING, JobStatus.BLOCKED]},
            },
            [
                {
                    "$set": {
                        "status": JobStatus.CANCELED,
                        "q": None,
                        "propagated": False,
                        "updated_at": "$$NOW",
                    }
                }
            ],
            return_document=ReturnDocument.AFTER,
        )
        if doc is not None:
            return CancelOutcome.CANCELED, to_out(doc)
        # A running job is stopped by its worker (heartbeat or finalize) or, if that worker is
        # gone, by the claim pass once the lease expires.
        doc = await db.jobs.find_one_and_update(
            {"_id": oid, "tenant_id": tenant_id, "status": JobStatus.RUNNING},
            [{"$set": {"cancel_requested": True, "updated_at": "$$NOW"}}],
            return_document=ReturnDocument.AFTER,
        )
        if doc is not None:
            return CancelOutcome.REQUESTED, to_out(doc)
        doc = await db.jobs.find_one({"_id": oid, "tenant_id": tenant_id})
        if doc is None:
            return CancelOutcome.NOT_FOUND, None
        if doc["status"] in TERMINAL:
            return CancelOutcome.TERMINAL, to_out(doc)
