from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from tests.helpers import claim_run, get, make_job, wait_until


async def test_higher_priority_claimed_first(db: Db, tenant: str, settings: Settings) -> None:
    by_priority = {p: await make_job(db, tenant, priority=p) for p in (1, 9, 5, 0)}
    order = []
    while (job := await claim_run(db, tenant, "W", settings)) is not None:
        order.append(job.id)
    assert order == [by_priority[p] for p in (9, 5, 1, 0)]


async def test_delayed_job_is_never_claimed_early(db: Db, tenant: str, settings: Settings) -> None:
    job_id = await make_job(db, tenant, delay_seconds=1.0, priority=9)
    run_at = (await get(db, job_id))["run_at"]
    assert await claim_run(db, tenant, "W", settings) is None

    job = await wait_until(lambda: claim_run(db, tenant, "W", settings), within=5)
    assert job.id == job_id
    claimed_at = (await get(db, job_id))["updated_at"]  # set from $$NOW by the claim itself
    assert claimed_at >= run_at
