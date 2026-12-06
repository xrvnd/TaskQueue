import asyncio
import uuid
from collections import Counter
from datetime import timedelta
from typing import Any

import pytest

from taskqueue.core.clock import db_now
from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.domain.schemas import JobCreate
from taskqueue.services.claim import ClaimedJob
from taskqueue.services.fairness import claim_next, register_tenant
from taskqueue.services.jobs import new_job_doc


@pytest.fixture
def long_lease(settings: Settings) -> Settings:
    # Claimed jobs are never finished in these tests; a long lease keeps expiry out of the counts.
    return settings.model_copy(update={"lease_seconds": 300.0})


async def _pool(db: Db, weights: dict[str, int]) -> tuple[str, dict[str, str]]:
    """A private scheduling pool with fresh tenant ids, so tests never share fairness state."""
    pool = f"pool-{uuid.uuid4().hex[:8]}"
    ids = {name: f"{name}-{uuid.uuid4().hex[:6]}" for name in weights}
    for name, weight in weights.items():
        await register_tenant(db, ids[name], weight, pool)
    return pool, ids


async def _backlog(db: Db, tenant: str, n: int, **fields: Any) -> None:
    now = await db_now(db)
    body = JobCreate(type="echo", **fields)
    await db.jobs.insert_many([new_job_doc(tenant, body, now) for _ in range(n)])


async def _claims(
    db: Db, pool: str, n: int, settings: Settings, workers: int = 3
) -> list[ClaimedJob]:
    """Up to n successful claims made by `workers` concurrent claimers, in completion order."""
    out: list[ClaimedJob] = []

    async def claimer(worker: str) -> None:
        while len(out) < n:
            job = await claim_next(db, worker, settings, pool)
            if job is None:
                return
            out.append(job)

    await asyncio.gather(*(claimer(f"w{i}") for i in range(workers)))
    assert len({j.id for j in out}) == len(out), "a job was claimed twice"
    return out[:n]


def _who(jobs: list[ClaimedJob], ids: dict[str, str]) -> list[str]:
    names = {v: k for k, v in ids.items()}
    return [names[j.tenant_id] for j in jobs]


async def test_weighted_shares_under_concurrent_claimers(db: Db, long_lease: Settings) -> None:
    pool, ids = await _pool(db, {"A": 1, "B": 1, "C": 3})
    for t in ids.values():
        await _backlog(db, t, 800)

    claimed = await _claims(db, pool, 1000, long_lease, workers=6)

    assert len(claimed) == 1000
    shares = Counter(_who(claimed, ids))
    for name, expected in (("A", 20.0), ("B", 20.0), ("C", 60.0)):
        assert abs(shares[name] / 10 - expected) <= 5, shares


async def test_late_tenant_is_not_starved(db: Db, long_lease: Settings) -> None:
    pool, ids = await _pool(db, {"A": 1, "B": 1, "C": 3})
    for t in ids.values():
        await _backlog(db, t, 1700)  # ~5k backlog
    await _claims(db, pool, 300, long_lease)

    late = f"D-{uuid.uuid4().hex[:6]}"
    await register_tenant(db, late, 1, pool)
    await _backlog(db, late, 5)
    after = [j.tenant_id for j in await _claims(db, pool, 40, long_lease)]

    positions = [i + 1 for i, t in enumerate(after) if t == late]
    # Share 1/6: serial SFQ serves it at 1, 7, 13, 19, 25. With W=3 concurrent claimers a stale
    # round can hand it up to 3 claims at once, which it then repays, so allow W rounds of skew.
    assert len(positions) == 5, positions
    assert positions[0] <= 3, positions  # arrives first: no waiting behind the backlog
    assert positions[-1] <= 25 + 3 * 4, positions


async def test_idle_tenant_gets_no_burst_on_return(db: Db, long_lease: Settings) -> None:
    pool, ids = await _pool(db, {"A": 1, "B": 1, "C": 3})
    await _backlog(db, ids["B"], 600)
    await _backlog(db, ids["C"], 600)
    first = _who(await _claims(db, pool, 300, long_lease), ids)
    assert "A" not in first

    # A was idle for 300 claims. With banked credit it would now take a long run of claims.
    await _backlog(db, ids["A"], 200)
    nxt = _who(await _claims(db, pool, 100, long_lease), ids)
    assert 15 <= nxt.count("A") <= 25, Counter(nxt)  # its 20% share, not a burst
    assert nxt[:10].count("A") <= 4, nxt[:10]


async def test_delayed_and_blocked_only_tenants_are_skipped(db: Db, long_lease: Settings) -> None:
    pool, ids = await _pool(db, {"A": 1, "Delayed": 1, "Blocked": 1})
    await _backlog(db, ids["A"], 100)
    await _backlog(db, ids["Delayed"], 10, delay_seconds=3600)
    blocked = [
        new_job_doc(ids["Blocked"], JobCreate(type="echo"), await db_now(db)) for _ in range(10)
    ]
    for doc in blocked:
        doc |= {"status": "blocked", "q": None}
    await db.jobs.insert_many(blocked)
    before = (await db.fair_state.find_one({"_id": pool}))["tenants"]

    claimed = await _claims(db, pool, 60, long_lease)

    # Every pick produced a run (no empty polls), all from the only tenant with eligible work.
    assert len(claimed) == 60
    assert set(_who(claimed, ids)) == {"A"}
    after = (await db.fair_state.find_one({"_id": pool}))["tenants"]
    for name in ("Delayed", "Blocked"):
        assert after[ids[name]] == before[ids[name]], f"{name} was charged without a claim"


async def test_single_backlogged_tenant_gets_all_capacity(db: Db, long_lease: Settings) -> None:
    pool, ids = await _pool(db, {"A": 1, "B": 1, "C": 3})
    await _backlog(db, ids["A"], 50)

    claimed = await _claims(db, pool, 1000, long_lease)

    # Idle tenants hold no capacity back: A's whole backlog drains, then nothing is left.
    assert len(claimed) == 50 and set(_who(claimed, ids)) == {"A"}
    assert await claim_next(db, "w", long_lease, pool) is None


async def test_priority_does_not_beat_fairness(db: Db, long_lease: Settings) -> None:
    pool, ids = await _pool(db, {"Hi": 1, "Lo": 1})
    await _backlog(db, ids["Hi"], 300, priority=9)
    await _backlog(db, ids["Lo"], 300, priority=0)
    shares = Counter(_who(await _claims(db, pool, 200, long_lease), ids))
    assert abs(shares["Hi"] - 100) <= 10, shares


async def test_priority_then_age_within_a_tenant(db: Db, long_lease: Settings) -> None:
    pool, ids = await _pool(db, {"A": 1})
    now = await db_now(db)
    order = [("p5-old", 5, 30), ("p0", 0, 60), ("p9", 9, 1), ("p5-new", 5, 10)]
    docs = []
    for name, priority, age in order:
        run_at = now - timedelta(seconds=age)
        doc = new_job_doc(ids["A"], JobCreate(type="echo", priority=priority, run_at=run_at), now)
        doc["payload"] = {"name": name}
        docs.append(doc)
    await db.jobs.insert_many(docs)

    claimed = []
    while (job := await claim_next(db, "w", long_lease, pool)) is not None:
        claimed.append(job.payload["name"])
    assert claimed == ["p9", "p5-old", "p5-new", "p0"]
