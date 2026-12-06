import asyncio
import uuid
from datetime import timedelta
from typing import Any

from taskqueue.core.clock import db_now
from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.services.claim import (
    CLAIM_INDEX,
    CLAIM_SORT,
    ClaimedJob,
    claim_filter,
    claim_one,
    claim_pipeline,
    is_run_for,
)
from tests.helpers import make_job


def _plan_nodes(explain: dict[str, Any]) -> list[dict[str, Any]]:
    node = explain["queryPlanner"]["winningPlan"]
    node = node.get("queryPlan", node)
    nodes = []
    while node:
        nodes.append(node)
        node = node.get("inputStage")
    return nodes


async def test_claim_query_uses_index(db: Db, tenant: str, settings: Settings) -> None:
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

    # Explain the exact command the worker sends (explain never applies the update).
    explain = await db.command(
        "explain",
        {
            "findAndModify": "jobs",
            "query": claim_filter(tenant),
            "sort": dict(CLAIM_SORT),
            "update": claim_pipeline("explain", settings),
            "new": True,
        },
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


async def test_concurrent_claimers_claim_each_job_exactly_once(db: Db, settings: Settings) -> None:
    jobs_per_round, claimers = 100, 50
    for round_ in range(20):
        tenant = f"claim-race-{round_}-{uuid.uuid4().hex[:6]}"
        ids = {await make_job(db, tenant, payload={"n": i}) for i in range(jobs_per_round)}

        async def claimer(worker: str, tenant: str = tenant) -> list[ClaimedJob]:
            got = []
            while (doc := await claim_one(db, tenant, worker, settings)) is not None:
                assert is_run_for(doc, worker)
                got.append(ClaimedJob.from_doc(doc))
            return got

        results = await asyncio.gather(*(claimer(f"w{i}") for i in range(claimers)))
        claimed = [j for batch in results for j in batch]
        assert len(claimed) == jobs_per_round, "a job was lost or claimed twice"
        assert {j.id for j in claimed} == ids
        assert all(j.fence == 1 and j.attempts == 1 for j in claimed)
