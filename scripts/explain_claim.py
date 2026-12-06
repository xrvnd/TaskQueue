"""Seeds ~100k mixed jobs into a scratch DB and explains both claim-filter variants."""

import asyncio
import json
import random
from datetime import datetime, timedelta
from typing import Any

from taskqueue.core.clock import db_now
from taskqueue.core.config import get_settings
from taskqueue.core.db import connect, ensure_indexes
from taskqueue.services.claim import CLAIM_SORT, claim_filter, claim_pipeline

TENANTS = ["acme", "globex", "initech"]
N = 100_000


def claim_filter_literal(tenant_id: str, now: datetime) -> dict[str, Any]:
    return {"tenant_id": tenant_id, "q": "ready", "available_at": {"$lte": now}}


def summarize(explain: dict[str, Any]) -> dict[str, Any]:
    stats = explain["executionStats"]
    stages: list[str] = []
    node = explain["queryPlanner"]["winningPlan"]
    node = node.get("queryPlan", node)
    index = None
    bounds = None
    filters = []
    while node:
        stages.append(node["stage"])
        index = node.get("indexName", index)
        bounds = node.get("indexBounds", bounds)
        if "filter" in node:
            filters.append(node["filter"])
        node = node.get("inputStage")
    return {
        "stages": " <- ".join(stages),
        "indexName": index,
        "indexBounds": bounds,
        "residualFilters": filters,
        "nReturned": stats["nReturned"],
        "totalKeysExamined": stats["totalKeysExamined"],
        "totalDocsExamined": stats["totalDocsExamined"],
        "executionTimeMillis": stats["executionTimeMillis"],
    }


async def main() -> None:
    settings = get_settings()
    client, _ = connect(settings)
    db = client["taskqueue_explain"]
    await db.jobs.drop()
    await ensure_indexes(db)
    now = await db_now(db)
    rng = random.Random(7)
    docs = []
    for _ in range(N):
        roll = rng.random()
        at = now - timedelta(seconds=rng.randint(1, 3600))
        doc: dict[str, Any] = {
            "tenant_id": rng.choice(TENANTS),
            "priority": rng.randint(0, 9),
            "available_at": at,
            "q": "ready",
        }
        if doc["tenant_id"] == "acme" and doc["priority"] == 9:
            # Adversarial: acme's highest-priority keys are all delayed, so a scan that cannot
            # bound available_at must walk past every one of them before finding due work.
            doc |= {"status": "pending", "available_at": now + timedelta(hours=1)}
        elif roll < 0.40:
            doc |= {"status": "succeeded", "q": None}
        elif roll < 0.45:
            doc |= {"status": "dead", "q": None}
        elif roll < 0.60:
            doc |= {"status": "pending", "available_at": now + timedelta(hours=1)}
        elif roll < 0.70:
            doc |= {"status": "running", "available_at": now + timedelta(seconds=30)}
        else:
            doc |= {"status": "pending"}
        docs.append(doc)
    await db.jobs.insert_many(docs)

    variants = {
        "expr_NOW": claim_filter("acme"),
        "literal_hello_localTime": claim_filter_literal("acme", await db_now(db)),
    }
    out = {}
    for name, flt in variants.items():
        explain = await db.command(
            "explain",
            {"find": "jobs", "filter": flt, "sort": dict(CLAIM_SORT), "limit": 1},
            verbosity="executionStats",
        )
        out[name] = summarize(explain)
    # The command the worker actually sends; explain does not apply the update.
    explain = await db.command(
        "explain",
        {
            "findAndModify": "jobs",
            "query": claim_filter("acme"),
            "sort": dict(CLAIM_SORT),
            "update": claim_pipeline("explain", settings),
            "new": True,
        },
        verbosity="executionStats",
    )
    out["findAndModify_expr_NOW"] = summarize(explain)
    print(json.dumps(out, indent=2, default=str))
    await client.drop_database("taskqueue_explain")
    await client.close()


if __name__ == "__main__":
    asyncio.run(main())
