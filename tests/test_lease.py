import pytest

from taskqueue.core.clock import db_now
from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.services.claim import claim_one
from taskqueue.services.fencing import Rejection, classify_rejection, heartbeat
from taskqueue.services.retry import backoff
from tests.helpers import claim_run, get, make_job, wait_until


@pytest.fixture
def fast(settings: Settings) -> Settings:
    return settings.model_copy(update={"lease_seconds": 1.0})


async def test_live_lease_is_not_reclaimable(db: Db, tenant: str, fast: Settings) -> None:
    await make_job(db, tenant)
    assert await claim_run(db, tenant, "A", fast) is not None
    assert await claim_one(db, tenant, "B", fast) is None


async def test_expired_lease_backs_off_then_reruns_with_new_fence(
    db: Db, tenant: str, fast: Settings
) -> None:
    job_id = await make_job(db, tenant)
    first = await claim_run(db, tenant, "A", fast)
    assert first is not None and first.fence == 1

    # The claim pass that finds the expired lease settles it as a retry, without running it.
    settled = await wait_until(lambda: claim_one(db, tenant, "B", fast), within=5)
    assert settled["status"] == "pending"
    assert (settled["fence"], settled["attempts"]) == (1, 1)
    assert settled["errors"][-1]["message"] == "lease expired"
    delay = (settled["available_at"] - settled["updated_at"]).total_seconds()
    full = backoff(1, fast.backoff_base, fast.backoff_cap, 1.0)
    assert full * 0.5 - 0.002 <= delay <= full + 0.002

    rerun = await wait_until(lambda: claim_run(db, tenant, "B", fast), within=5)
    assert rerun.id == job_id
    assert (rerun.fence, rerun.attempts) == (2, 2)


async def test_heartbeat_after_expiry_is_rejected(db: Db, tenant: str, fast: Settings) -> None:
    job_id = await make_job(db, tenant)
    job = await claim_run(db, tenant, "A", fast)
    assert job is not None
    lease_until = (await get(db, job_id))["lease_until"]

    async def expired() -> bool:
        return await db_now(db) > lease_until

    await wait_until(expired, within=5)
    # Nobody has reclaimed it yet: the lease check in the fenced filter alone rejects the zombie.
    assert await heartbeat(db, job, fast) is None
    assert await classify_rejection(db, job) == Rejection.LOST_LEASE


async def test_expired_lease_on_last_attempt_goes_dead(db: Db, tenant: str, fast: Settings) -> None:
    job_id = await make_job(db, tenant, max_attempts=1)
    assert await claim_run(db, tenant, "A", fast) is not None
    settled = await wait_until(lambda: claim_one(db, tenant, "B", fast), within=5)
    assert settled["_id"] == job_id
    assert settled["status"] == "dead"
    assert settled["attempts"] == 1
    assert settled["q"] is None and settled["propagated"] is False
