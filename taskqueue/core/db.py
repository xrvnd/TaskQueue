from typing import Any

from pymongo import ASCENDING, DESCENDING, AsyncMongoClient, IndexModel
from pymongo.asynchronous.database import AsyncDatabase

from taskqueue.core.config import Settings

Db = AsyncDatabase[dict[str, Any]]


def connect(settings: Settings) -> tuple[AsyncMongoClient[dict[str, Any]], Db]:
    # tz_aware so every datetime read back is UTC-aware, matching $$NOW.
    client: AsyncMongoClient[dict[str, Any]] = AsyncMongoClient(settings.mongo_uri, tz_aware=True)
    return client, client[settings.mongo_db]


async def ensure_indexes(db: Db) -> None:
    # create_indexes is idempotent: re-running with identical specs is a no-op.
    await db.jobs.create_indexes(
        [
            IndexModel(
                [("tenant_id", ASCENDING), ("priority", DESCENDING), ("available_at", ASCENDING)],
                name="claim_ready",
                partialFilterExpression={"q": "ready"},
            ),
            IndexModel(
                [("tenant_id", ASCENDING), ("idempotency_key", ASCENDING)],
                name="idempotency",
                unique=True,
                partialFilterExpression={"idempotency_key": {"$exists": True}},
            ),
            IndexModel([("depends_on", ASCENDING)], name="children"),
            IndexModel(
                [("schedule_id", ASCENDING), ("tick", ASCENDING)],
                name="cron_tick",
                unique=True,
                partialFilterExpression={"schedule_id": {"$exists": True}},
            ),
            IndexModel(
                [("tenant_id", ASCENDING), ("status", ASCENDING), ("_id", DESCENDING)],
                name="tenant_status",
            ),
            IndexModel(
                [("tenant_id", ASCENDING), ("type", ASCENDING), ("_id", DESCENDING)],
                name="tenant_type",
            ),
            IndexModel(
                [("propagated", ASCENDING), ("updated_at", ASCENDING)],
                name="repair_sweep",
                partialFilterExpression={"propagated": False},
            ),
        ]
    )
    await db.tenants.create_indexes([IndexModel([("key_hash", ASCENDING)], unique=True)])
    await db.schedules.create_indexes(
        [IndexModel([("enabled", ASCENDING), ("next_run_at", ASCENDING)])]
    )
