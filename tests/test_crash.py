from taskqueue.core.db import Db
from tests.helpers import get, make_job, spawn_worker, stop, wait_until


async def test_sigkilled_worker_job_finishes_elsewhere(db: Db, worker_tenant: str) -> None:
    job_id = await make_job(db, worker_tenant, type="sleep", payload={"seconds": 1.5})
    a = await spawn_worker("crash-A")
    b = None
    try:

        async def running_on_a() -> bool:
            doc = await get(db, job_id)
            return doc["status"] == "running" and doc["worker_id"] == "crash-A"

        await wait_until(running_on_a, within=15)
        a.kill()  # SIGKILL: no cleanup, no release; only the lease can recover the job.
        await a.wait()

        b = await spawn_worker("crash-B")

        async def done() -> bool:
            return (await get(db, job_id))["status"] == "succeeded"

        await wait_until(done, within=20)
    finally:
        await stop(a, b)

    doc = await get(db, job_id)
    assert doc["worker_id"] == "crash-B"
    assert (doc["attempts"], doc["fence"]) == (2, 2)
    assert doc["errors"][-1]["message"] == "lease expired"
    assert doc["errors"][-1]["worker_id"] == "crash-A"
