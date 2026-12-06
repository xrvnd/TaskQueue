import asyncio
import os
import sys
import time
from collections.abc import Awaitable, Callable
from typing import Any

from bson import ObjectId

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.domain.schemas import JobCreate
from taskqueue.services.claim import ClaimedJob, claim_one, is_run_for
from taskqueue.services.jobs import create_job


async def wait_until[T](
    probe: Callable[[], Awaitable[T | None]], within: float = 10.0, interval: float = 0.05
) -> T:
    """Polls `probe` until it returns something truthy; fails the test on timeout."""
    deadline = time.monotonic() + within
    while True:
        value = await probe()
        if value:
            return value
        if time.monotonic() > deadline:
            raise AssertionError(f"condition not met within {within}s")
        await asyncio.sleep(interval)


async def make_job(db: Db, tenant: str, **fields: Any) -> ObjectId:
    job, _ = await create_job(
        db, tenant, JobCreate(type=fields.pop("type", "echo"), **fields), None
    )
    return ObjectId(job.id)


async def claim_run(db: Db, tenant: str, worker: str, settings: Settings) -> ClaimedJob | None:
    """One claim probe that only reports a started run (expired-lease settlements return None)."""
    doc = await claim_one(db, tenant, worker, settings)
    return ClaimedJob.from_doc(doc) if doc and is_run_for(doc, worker) else None


async def get(db: Db, job_id: ObjectId) -> dict[str, Any]:
    doc = await db.jobs.find_one({"_id": job_id})
    assert doc is not None
    return doc


async def spawn_worker(worker_id: str) -> asyncio.subprocess.Process:
    """A real worker process against the test DB (short timings come from the tests env)."""
    env = os.environ | {"WORKER_ID": worker_id}
    return await asyncio.create_subprocess_exec(sys.executable, "-m", "taskqueue.worker", env=env)


async def stop(*procs: asyncio.subprocess.Process | None) -> None:
    for proc in procs:
        if proc and proc.returncode is None:
            proc.kill()
            await proc.wait()
