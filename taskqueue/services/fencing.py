"""Writes made by the worker holding a lease. Each one is a single conditional update that lands
only while the caller still holds the current fence and an unexpired lease."""

import random
from enum import StrEnum
from typing import Any

from pymongo import ReturnDocument

from taskqueue.core.clock import db_now
from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.domain.enums import TERMINAL, JobStatus
from taskqueue.services.claim import ClaimedJob
from taskqueue.services.retry import backoff


class Rejection(StrEnum):
    LOST_LEASE = "lost_lease"
    CANCEL_REQUESTED = "cancel_requested"
    ALREADY_TERMINAL = "already_terminal"


def _fenced(job: ClaimedJob, *, no_cancel: bool) -> dict[str, Any]:
    flt: dict[str, Any] = {
        "_id": job.id,
        "fence": job.fence,
        "status": JobStatus.RUNNING,
        "$expr": {"$gt": ["$lease_until", "$$NOW"]},
    }
    if no_cancel:
        flt["cancel_requested"] = False
    return flt


def _after_ms(ms: int) -> dict[str, Any]:
    return {"$dateAdd": {"startDate": "$$NOW", "unit": "millisecond", "amount": ms}}


def _push_error(job: ClaimedJob, message: str) -> dict[str, Any]:
    entry = {
        "at": "$$NOW",
        "worker_id": {"$literal": job.worker_id},
        "attempt": job.attempts,
        "message": {"$literal": message},
    }
    return {"$slice": [{"$concatArrays": ["$errors", [entry]]}, -10]}


async def heartbeat(db: Db, job: ClaimedJob, settings: Settings) -> dict[str, Any] | None:
    """Extends the lease. Returns the job (for cancel_requested), or None once the lease is lost."""
    lease = _after_ms(int(settings.lease_seconds * 1000))
    doc: dict[str, Any] | None = await db.jobs.find_one_and_update(
        _fenced(job, no_cancel=False),
        [{"$set": {"lease_until": lease, "available_at": lease, "updated_at": "$$NOW"}}],
        projection={"cancel_requested": 1},
        return_document=ReturnDocument.AFTER,
    )
    return doc


async def complete(db: Db, job: ClaimedJob, result: Any) -> bool:
    res = await db.jobs.update_one(
        _fenced(job, no_cancel=True),
        [
            {
                "$set": {
                    "status": JobStatus.SUCCEEDED,
                    "result": {"$literal": result},
                    "q": None,
                    "lease_until": None,
                    "propagated": False,
                    "updated_at": "$$NOW",
                }
            }
        ],
    )
    return res.modified_count == 1


async def fail(db: Db, job: ClaimedJob, message: str, permanent: bool, settings: Settings) -> bool:
    """Retry with backoff while attempts remain, else dead. Attempts were counted at claim time."""
    if permanent or job.attempts >= job.max_attempts:
        change: dict[str, Any] = {"status": JobStatus.DEAD, "q": None, "propagated": False}
    else:
        delay = backoff(job.attempts, settings.backoff_base, settings.backoff_cap, random.random())
        change = {
            "status": JobStatus.PENDING,
            "q": "ready",
            "available_at": _after_ms(int(delay * 1000)),
        }
    change |= {
        "lease_until": None,
        "error": {"$literal": message},
        "errors": _push_error(job, message),
        "updated_at": "$$NOW",
    }
    res = await db.jobs.update_one(_fenced(job, no_cancel=True), [{"$set": change}])
    return res.modified_count == 1


async def cancel_ack(db: Db, job: ClaimedJob) -> bool:
    res = await db.jobs.update_one(
        _fenced(job, no_cancel=False),
        [
            {
                "$set": {
                    "status": JobStatus.CANCELED,
                    "q": None,
                    "lease_until": None,
                    "propagated": False,
                    "updated_at": "$$NOW",
                }
            }
        ],
    )
    return res.modified_count == 1


SHUTDOWN_RELEASE = "released on worker shutdown"


async def release(db: Db, job: ClaimedJob) -> JobStatus | None:
    """Hands the job back on shutdown; returns the resulting status, or None if rejected.

    The attempt stays counted (the run did start), so a job on its last attempt becomes dead
    instead of pending: decided inside the update from the document's own counters.
    """
    exhausted = {"$gte": ["$attempts", "$max_attempts"]}
    entry = {
        "at": "$$NOW",
        "worker_id": {"$literal": job.worker_id},
        "attempt": "$attempts",
        "message": SHUTDOWN_RELEASE,
    }
    doc = await db.jobs.find_one_and_update(
        _fenced(job, no_cancel=False),
        [
            {
                "$set": {
                    "status": {"$cond": [exhausted, JobStatus.DEAD, JobStatus.PENDING]},
                    "q": {"$cond": [exhausted, None, "ready"]},
                    "available_at": "$$NOW",
                    "lease_until": None,
                    "propagated": {"$cond": [exhausted, False, "$propagated"]},
                    "error": {"$cond": [exhausted, SHUTDOWN_RELEASE, "$error"]},
                    "errors": {
                        "$cond": [
                            exhausted,
                            {"$slice": [{"$concatArrays": ["$errors", [entry]]}, -10]},
                            "$errors",
                        ]
                    },
                    "updated_at": "$$NOW",
                }
            }
        ],
        projection={"status": 1},
        return_document=ReturnDocument.AFTER,
    )
    return JobStatus(doc["status"]) if doc else None


async def classify_rejection(db: Db, job: ClaimedJob) -> Rejection:
    """Explains why a fenced write matched nothing. Diagnostic only: never used to decide a write
    except that CANCEL_REQUESTED tells the caller to send the (itself fenced) cancel-ack."""
    doc = await db.jobs.find_one(
        {"_id": job.id}, {"fence": 1, "status": 1, "lease_until": 1, "cancel_requested": 1}
    )
    if doc is None or doc["fence"] != job.fence:
        return Rejection.LOST_LEASE
    if doc["status"] in TERMINAL:
        return Rejection.ALREADY_TERMINAL
    if doc["status"] != JobStatus.RUNNING or doc["lease_until"] <= await db_now(db):
        return Rejection.LOST_LEASE
    if doc["cancel_requested"]:
        return Rejection.CANCEL_REQUESTED
    return Rejection.LOST_LEASE
