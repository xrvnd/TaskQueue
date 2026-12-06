from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from bson import ObjectId
from pymongo import ReturnDocument

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.domain.enums import JobStatus
from taskqueue.services.retry import backoff_ms_expr

CLAIM_SORT = [("priority", -1), ("available_at", 1)]
CLAIM_INDEX = "claim_ready"


class Action(StrEnum):
    RUN = "run"
    RETRY = "retry"
    DEAD = "dead"
    CANCEL = "cancel"


@dataclass(frozen=True)
class ClaimedJob:
    id: ObjectId
    tenant_id: str
    type: str
    payload: dict[str, Any]
    fence: int
    attempts: int
    max_attempts: int
    timeout_seconds: float
    worker_id: str

    @classmethod
    def from_doc(cls, doc: dict[str, Any]) -> "ClaimedJob":
        return cls(
            id=doc["_id"],
            tenant_id=doc["tenant_id"],
            type=doc["type"],
            payload=doc["payload"],
            fence=doc["fence"],
            attempts=doc["attempts"],
            max_attempts=doc["max_attempts"],
            timeout_seconds=doc["timeout_seconds"],
            worker_id=doc["worker_id"],
        )


def claim_filter(tenant_id: str) -> dict[str, Any]:
    # $$NOW is folded to a constant and used as the available_at index bound (see DSA.md).
    return {"tenant_id": tenant_id, "q": "ready", "$expr": {"$lte": ["$available_at", "$$NOW"]}}


def _by_action(run: Any, retry: Any, dead: Any, cancel: Any) -> dict[str, Any]:
    pairs = ((Action.RUN, run), (Action.RETRY, retry), (Action.DEAD, dead), (Action.CANCEL, cancel))
    return {
        "$switch": {"branches": [{"case": {"$eq": ["$_action", a]}, "then": v} for a, v in pairs]}
    }


def claim_pipeline(worker_id: str, settings: Settings) -> list[dict[str, Any]]:
    lease_until = {
        "$dateAdd": {
            "startDate": "$$NOW",
            "unit": "millisecond",
            "amount": int(settings.lease_seconds * 1000),
        }
    }
    retry_at = {
        "$dateAdd": {
            "startDate": "$$NOW",
            "unit": "millisecond",
            "amount": backoff_ms_expr("$attempts", settings.backoff_base, settings.backoff_cap),
        }
    }
    expired_error = {
        "$slice": [
            {
                "$concatArrays": [
                    "$errors",
                    [
                        {
                            "at": "$$NOW",
                            "worker_id": "$worker_id",
                            "attempt": "$attempts",
                            "message": "lease expired",
                        }
                    ],
                ]
            },
            -10,
        ]
    }
    return [
        # Stage 1 decides once from the matched document; stage 2 only applies that decision,
        # so attempts and fence move only when a run actually starts.
        {
            "$set": {
                "_action": {
                    "$switch": {
                        "branches": [
                            {"case": "$cancel_requested", "then": Action.CANCEL},
                            {
                                "case": {
                                    "$and": [
                                        {"$eq": ["$status", JobStatus.RUNNING]},
                                        {"$gte": ["$attempts", "$max_attempts"]},
                                    ]
                                },
                                "then": Action.DEAD,
                            },
                            {"case": {"$eq": ["$status", JobStatus.RUNNING]}, "then": Action.RETRY},
                        ],
                        "default": Action.RUN,
                    }
                }
            }
        },
        {
            "$set": {
                "status": _by_action(
                    JobStatus.RUNNING, JobStatus.PENDING, JobStatus.DEAD, JobStatus.CANCELED
                ),
                "fence": _by_action({"$add": ["$fence", 1]}, "$fence", "$fence", "$fence"),
                "attempts": _by_action(
                    {"$add": ["$attempts", 1]}, "$attempts", "$attempts", "$attempts"
                ),
                "worker_id": _by_action(
                    {"$literal": worker_id}, "$worker_id", "$worker_id", "$worker_id"
                ),
                "lease_until": _by_action(lease_until, None, None, None),
                "available_at": _by_action(lease_until, retry_at, "$available_at", "$available_at"),
                "errors": _by_action("$errors", expired_error, expired_error, "$errors"),
                "error": _by_action("$error", "lease expired", "lease expired", "$error"),
                "q": _by_action("ready", "ready", None, None),
                "propagated": _by_action("$propagated", "$propagated", False, False),
                "updated_at": "$$NOW",
            }
        },
        {"$unset": "_action"},
    ]


async def claim_one(
    db: Db, tenant_id: str, worker_id: str, settings: Settings
) -> dict[str, Any] | None:
    """One atomic step on the tenant's best eligible job: start it, or settle an expired lease.

    Returns the job after the step, or None if the tenant has nothing eligible. The caller runs
    the job only when it comes back `running` with its own worker_id.
    """
    doc: dict[str, Any] | None = await db.jobs.find_one_and_update(
        claim_filter(tenant_id),
        claim_pipeline(worker_id, settings),
        sort=CLAIM_SORT,
        return_document=ReturnDocument.AFTER,
    )
    return doc


def is_run_for(doc: dict[str, Any], worker_id: str) -> bool:
    return bool(doc["status"] == JobStatus.RUNNING and doc["worker_id"] == worker_id)
