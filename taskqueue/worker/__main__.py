import asyncio
import logging
import random
import signal

from pymongo.errors import PyMongoError

from taskqueue.core.config import Settings, get_settings
from taskqueue.core.db import Db, connect
from taskqueue.services.claim import ClaimedJob, claim_one, is_run_for
from taskqueue.worker.runner import run_job

log = logging.getLogger("taskqueue.worker")


async def _tenant_order(db: Db) -> list[str]:
    tenants = [
        str(d["_id"]) async for d in db.fair_state.find({"_id": {"$ne": "global"}}, {"_id": 1})
    ]
    random.shuffle(tenants)
    return tenants


async def work_once(db: Db, settings: Settings, stopping: asyncio.Event) -> bool:
    """Probes tenants until one run is executed. Returns False when nothing was runnable."""
    for tenant_id in await _tenant_order(db):
        while not stopping.is_set():
            doc = await claim_one(db, tenant_id, settings.worker_id, settings)
            if doc is None:
                break
            if is_run_for(doc, settings.worker_id):
                await run_job(db, ClaimedJob.from_doc(doc), settings, stopping)
                return True
            # An expired lease was settled (retry/dead/cancel); the tenant may have more work.
            log.info(
                "expired lease settled as %s job_id=%s tenant_id=%s worker_id=%s fence=%s",
                doc["status"],
                doc["_id"],
                tenant_id,
                settings.worker_id,
                doc["fence"],
            )
    return False


async def _pause(stopping: asyncio.Event, seconds: float) -> None:
    try:
        async with asyncio.timeout(seconds):
            await stopping.wait()
    except TimeoutError:
        pass


async def main() -> None:
    settings = get_settings()
    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stopping.set)
    client, db = connect(settings)
    log.info("worker %s started", settings.worker_id)
    failures = 0
    try:
        while not stopping.is_set():
            try:
                ran = await work_once(db, settings, stopping)
                failures = 0
            except PyMongoError as exc:
                # A DB outage must never kill the worker: back off (capped, jittered) and retry.
                failures += 1
                delay = min(30.0, 0.5 * 2**failures) * random.uniform(0.5, 1.0)
                log.warning("db error (%s); retrying in %.1fs", exc, delay)
                await _pause(stopping, delay)
                continue
            if not ran:
                await _pause(stopping, random.uniform(settings.poll_min, settings.poll_max))
    finally:
        await client.close()
        log.info("worker %s stopped", settings.worker_id)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(main())
