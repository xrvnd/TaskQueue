from datetime import timedelta
from typing import Any

from taskqueue.core.clock import db_now
from taskqueue.core.db import Db
from taskqueue.services.claim import CLAIM_INDEX, CLAIM_SORT, claim_filter


def _plan_nodes(explain: dict[str, Any]) -> list[dict[str, Any]]:
    node = explain["queryPlanner"]["winningPlan"]
    node = node.get("queryPlan", node)
    nodes = []
    while node:
        nodes.append(node)
        node = node.get("inputStage")
    return nodes


async def test_claim_query_uses_index(db: Db, tenant: str) -> None:
    now = await db_now(db)
    docs = []
    for i in range(300):
        doc: dict[str, Any] = {"tenant_id": tenant, "priority": i % 10, "q": "ready"}
        if i % 10 == 9:
            # Highest-priority keys are all delayed: an unbounded scan would walk all of them.
            doc["available_at"] = now + timedelta(hours=1)
        elif i % 3 == 0:
            doc |= {"q": None, "available_at": now}
        else:
            doc["available_at"] = now - timedelta(seconds=i)
        docs.append(doc)
    await db.jobs.insert_many(docs)

    explain = await db.command(
        "explain",
        {"find": "jobs", "filter": claim_filter(tenant), "sort": dict(CLAIM_SORT), "limit": 1},
        verbosity="executionStats",
    )
    nodes = _plan_nodes(explain)
    stages = [n["stage"] for n in nodes]
    assert "COLLSCAN" not in stages and "SORT" not in stages, stages
    ixscan = next(n for n in nodes if n["stage"] == "IXSCAN")
    assert ixscan["indexName"] == CLAIM_INDEX
    stats = explain["executionStats"]
    assert stats["nReturned"] == 1
    assert stats["totalDocsExamined"] == 1
    assert stats["totalKeysExamined"] <= 3
