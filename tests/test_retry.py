import asyncio
import random

import pytest

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.services.retry import backoff, backoff_ms_expr
from taskqueue.worker.runner import Outcome, run_job
from tests.helpers import claim_run, get, make_job, wait_until

BASE, CAP = 2.0, 300.0


def _bounds(attempt: int) -> tuple[float, float]:
    full = min(CAP, BASE * 2 ** (attempt - 1))
    return full * 0.5, full


@pytest.mark.parametrize("attempt", range(1, 12))
def test_backoff_within_jitter_range_and_cap(attempt: int) -> None:
    lo, hi = _bounds(attempt)
    samples = [backoff(attempt, BASE, CAP, random.random()) for _ in range(500)]
    assert all(lo <= d <= hi for d in samples)
    assert hi <= CAP
    # The jitter really spans the range rather than collapsing to one end.
    assert min(samples) < lo + (hi - lo) * 0.2 and max(samples) > hi - (hi - lo) * 0.2


def test_backoff_grows_exponentially_until_cap() -> None:
    full = [backoff(n, BASE, CAP, 1.0) for n in range(1, 12)]
    assert full[:8] == [2, 4, 8, 16, 32, 64, 128, 256]
    assert full[8:] == [CAP] * 3


async def test_pipeline_backoff_matches_python_formula(db: Db) -> None:
    """The claim pipeline's expired-lease delay is the same formula, evaluated by MongoDB."""
    docs = [{"attempts": n} for n in range(1, 12) for _ in range(100)]
    cursor = await db.aggregate(
        [
            {"$documents": docs},
            {"$project": {"attempts": 1, "ms": backoff_ms_expr("$attempts", BASE, CAP)}},
        ]
    )
    async for row in cursor:
        lo, hi = _bounds(row["attempts"])
        assert lo * 1000 - 1 <= row["ms"] <= hi * 1000


async def _run_until_dead(db: Db, tenant: str, settings: Settings) -> int:
    runs = 0
    while True:
        worker = f"w{runs}"
        job = await wait_until(lambda w=worker: claim_run(db, tenant, w, settings), within=5)
        runs += 1
        assert await run_job(db, job, settings, asyncio.Event()) == Outcome.FAILED
        if (await get(db, job.id))["status"] == "dead":
            return runs


async def test_poison_job_dead_after_max_attempts_with_history(
    db: Db, tenant: str, settings: Settings
) -> None:
    job_id = await make_job(db, tenant, type="fail", payload={"message": "poison"}, max_attempts=3)
    assert await _run_until_dead(db, tenant, settings) == 3
    doc = await get(db, job_id)
    assert (doc["status"], doc["attempts"], doc["q"]) == ("dead", 3, None)
    assert [e["attempt"] for e in doc["errors"]] == [1, 2, 3]
    assert [e["worker_id"] for e in doc["errors"]] == ["w0", "w1", "w2"]
    assert all(e["message"] == "RuntimeError: poison" for e in doc["errors"])
    times = [e["at"] for e in doc["errors"]]
    assert times == sorted(times)
    assert doc["error"] == "RuntimeError: poison"


async def test_permanent_error_skips_retries(db: Db, tenant: str, settings: Settings) -> None:
    job_id = await make_job(db, tenant, type="fail", payload={"permanent": True}, max_attempts=5)
    assert await _run_until_dead(db, tenant, settings) == 1
    doc = await get(db, job_id)
    assert (doc["status"], doc["attempts"], len(doc["errors"])) == ("dead", 1, 1)
    assert doc["errors"][0]["message"].startswith("PermanentError")


async def test_timeout_counts_as_failure_and_retries(
    db: Db, tenant: str, settings: Settings
) -> None:
    job_id = await make_job(db, tenant, type="sleep", payload={"seconds": 30}, timeout_seconds=0.3)
    job = await claim_run(db, tenant, "W", settings)
    assert job is not None
    assert await asyncio.wait_for(run_job(db, job, settings, asyncio.Event()), 5) == Outcome.FAILED
    doc = await get(db, job_id)
    assert doc["status"] == "pending" and doc["attempts"] == 1
    assert doc["errors"][-1]["message"] == "timed out after 0.3s"
    delay = (doc["available_at"] - doc["updated_at"]).total_seconds()
    full = backoff(1, settings.backoff_base, settings.backoff_cap, 1.0)
    assert full * 0.5 - 0.002 <= delay <= full + 0.002
