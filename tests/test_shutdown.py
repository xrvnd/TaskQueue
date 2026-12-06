import asyncio
import signal

from bson import ObjectId

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.services.claim import claim_one
from taskqueue.services.fencing import SHUTDOWN_RELEASE, fail
from tests.helpers import claim_run, get, make_job, spawn_worker, stop, wait_until


async def _sigterm_mid_run(db: Db, job_id: ObjectId, worker_id: str, attempt: int) -> None:
    """Runs a real worker until it is executing `attempt` of the job, then SIGTERMs it.

    The job sleeps 30s and the tests env sets SHUTDOWN_GRACE=1, so the release path must fire.
    """
    proc = await spawn_worker(worker_id)
    try:

        async def running() -> bool:
            doc = await get(db, job_id)
            return doc["status"] == "running" and doc["attempts"] == attempt

        await wait_until(running, within=15)
        proc.send_signal(signal.SIGTERM)
        assert await asyncio.wait_for(proc.wait(), 10) == 0
    finally:
        await stop(proc)


async def test_sigterm_with_attempts_left_requeues(db: Db, worker_tenant: str) -> None:
    job_id = await make_job(db, worker_tenant, type="sleep", payload={"seconds": 30})
    await _sigterm_mid_run(db, job_id, "term-A", attempt=1)
    doc = await get(db, job_id)
    assert doc["status"] == "pending" and doc["q"] == "ready"
    assert (doc["attempts"], doc["fence"]) == (1, 1)  # the started run stays counted


async def test_sigterm_on_final_attempt_goes_dead(
    db: Db, worker_tenant: str, settings: Settings
) -> None:
    job_id = await make_job(
        db, worker_tenant, type="sleep", payload={"seconds": 30}, max_attempts=2
    )
    # Attempt 1 fails normally and is retried.
    first = await claim_run(db, worker_tenant, "first", settings)
    assert first is not None
    assert await fail(db, first, "boom", permanent=False, settings=settings)

    # Attempt 2 is interrupted by SIGTERM: no attempts left, so it must not go back to pending.
    await _sigterm_mid_run(db, job_id, "term-B", attempt=2)
    doc = await get(db, job_id)
    assert doc["status"] == "dead" and doc["q"] is None and doc["propagated"] is False
    assert (doc["attempts"], doc["fence"]) == (2, 2)
    assert doc["errors"][-1]["message"] == SHUTDOWN_RELEASE
    assert doc["errors"][-1]["worker_id"] == "term-B"

    # No third execution: nothing is claimable and the counters never move again.
    assert await claim_one(db, worker_tenant, "anyone", settings) is None
    assert (await get(db, job_id))["attempts"] == 2
