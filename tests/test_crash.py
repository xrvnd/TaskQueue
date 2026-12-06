import asyncio
import os
import sys
from collections.abc import AsyncIterator

import pytest_asyncio

from taskqueue.core.db import Db
from tests.helpers import get, make_job, wait_until


async def _spawn(worker_id: str) -> asyncio.subprocess.Process:
    env = os.environ | {"WORKER_ID": worker_id}
    return await asyncio.create_subprocess_exec(sys.executable, "-m", "taskqueue.worker", env=env)


@pytest_asyncio.fixture
async def crash_tenant(db: Db, tenant: str) -> AsyncIterator[str]:
    # Workers only probe tenants that have a fairness doc.
    await db.fair_state.insert_one({"_id": tenant, "weight": 1, "vtime": 0.0})
    yield tenant
    await db.fair_state.delete_one({"_id": tenant})


async def test_sigkilled_worker_job_finishes_elsewhere(db: Db, crash_tenant: str) -> None:
    job_id = await make_job(db, crash_tenant, type="sleep", payload={"seconds": 1.5})
    a = await _spawn("crash-A")
    b: asyncio.subprocess.Process | None = None
    try:

        async def running_on_a() -> bool:
            doc = await get(db, job_id)
            return doc["status"] == "running" and doc["worker_id"] == "crash-A"

        await wait_until(running_on_a, within=15)
        a.kill()  # SIGKILL: no cleanup, no release; only the lease can recover the job.
        await a.wait()

        b = await _spawn("crash-B")

        async def done() -> bool:
            return (await get(db, job_id))["status"] == "succeeded"

        await wait_until(done, within=20)
    finally:
        for proc in (a, b):
            if proc and proc.returncode is None:
                proc.kill()
                await proc.wait()

    doc = await get(db, job_id)
    assert doc["worker_id"] == "crash-B"
    assert (doc["attempts"], doc["fence"]) == (2, 2)
    assert doc["errors"][-1]["message"] == "lease expired"
    assert doc["errors"][-1]["worker_id"] == "crash-A"
