import asyncio
import time

import pytest
from pymongo.errors import ConnectionFailure

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.services.claim import claim_one
from taskqueue.services.fencing import (
    Rejection,
    classify_rejection,
    complete,
    fail,
    heartbeat,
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
