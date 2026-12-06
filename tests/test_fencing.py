import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import replace

import pytest
from pymongo.errors import ConnectionFailure

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.services.claim import ClaimedJob, claim_one
from taskqueue.services.fencing import (
    Rejection,
    cancel_ack,
    classify_rejection,
    complete,
    fail,
    heartbeat,
    release,
)
from taskqueue.worker import runner
from taskqueue.worker.runner import Outcome, run_job
from tests.helpers import claim_run, get, make_job, wait_until


async def test_zombie_worker_cannot_write_after_takeover(
    db: Db, tenant: str, settings: Settings
) -> None:
    fast = settings.model_copy(update={"lease_seconds": 1.0})
    job_id = await make_job(db, tenant)
    zombie = await claim_run(db, tenant, "A", fast)
    assert zombie is not None and zombie.fence == 1

    # A freezes past its lease; B settles the expiry and then takes the job over.
    await wait_until(lambda: claim_one(db, tenant, "B", fast), within=5)
    fresh = await wait_until(lambda: claim_run(db, tenant, "B", fast), within=5)
    assert fresh.fence == 2

    # A wakes up: every write it can make is rejected by the fence.
    assert await heartbeat(db, zombie, fast) is None
    assert await complete(db, zombie, {"by": "A"}) is False
    assert await fail(db, zombie, "boom", permanent=False, settings=fast) is False
    assert await classify_rejection(db, zombie) == Rejection.LOST_LEASE

    assert await complete(db, fresh, {"by": "B"}) is True
    doc = await get(db, job_id)
    assert doc["status"] == "succeeded"
    assert doc["result"] == {"by": "B"}
    assert doc["fence"] == 2


async def test_partitioned_worker_stops_its_handler(
    db: Db, tenant: str, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    fast = settings.model_copy(update={"lease_seconds": 0.6})
    await make_job(db, tenant, type="sleep", payload={"seconds": 30})
    job = await claim_run(db, tenant, "P", fast)
    assert job is not None

    async def unreachable(*_: object) -> None:
        raise ConnectionFailure("network partition")

    monkeypatch.setattr(runner, "heartbeat", unreachable)
    # No heartbeat can land, so after one lease of local (monotonic) time the worker must assume
    # another worker may own the job and stop, instead of running its 30s handler to the end.
    started = time.monotonic()
    outcome = await asyncio.wait_for(run_job(db, job, fast, asyncio.Event()), 5)
    assert outcome == Outcome.DISCARDED
    assert time.monotonic() - started < fast.lease_seconds + 0.5


WRITES: dict[str, Callable[[Db, ClaimedJob, Settings], Awaitable[object]]] = {
    "heartbeat": lambda db, job, s: heartbeat(db, job, s),
    "complete": lambda db, job, s: complete(db, job, "result"),
    "fail": lambda db, job, s: fail(db, job, "boom", permanent=False, settings=s),
    "cancel_ack": lambda db, job, s: cancel_ack(db, job),
    "release": lambda db, job, s: release(db, job),
}


@pytest.mark.parametrize("breach", ["none", "stale_fence", "lease_expired", "not_running"])
@pytest.mark.parametrize("write", list(WRITES))
async def test_every_worker_write_is_fenced(
    db: Db, tenant: str, settings: Settings, write: str, breach: str
) -> None:
    job_id = await make_job(db, tenant)
    job = await claim_run(db, tenant, "W", settings)
    assert job is not None
    if breach == "stale_fence":
        job = replace(job, fence=job.fence - 1)
    elif breach == "lease_expired":
        past = {"$dateSubtract": {"startDate": "$$NOW", "unit": "second", "amount": 1}}
        await db.jobs.update_one({"_id": job_id}, [{"$set": {"lease_until": past}}])
    elif breach == "not_running":
        await db.jobs.update_one({"_id": job_id}, {"$set": {"status": "pending"}})
    before = await get(db, job_id)

    landed = await WRITES[write](db, job, settings)

    if breach == "none":
        assert landed, "control: a valid lease holder's write must land"
    else:
        assert not landed
        assert await get(db, job_id) == before, "a rejected write must change nothing"
