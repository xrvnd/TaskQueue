import asyncio
import logging
import random
import signal

from pymongo.errors import PyMongoError

from taskqueue.core.config import Settings, get_settings
from taskqueue.core.db import Db, connect
from taskqueue.services.fairness import claim_next
from taskqueue.worker.maintenance import maintenance_loop
from taskqueue.worker.runner import run_job

log = logging.getLogger("taskqueue.worker")


async def work_once(db: Db, settings: Settings, stopping: asyncio.Event) -> bool:
    """Claims and runs one job. Returns False when no tenant had anything runnable."""
    job = await claim_next(db, settings.worker_id, settings)
    if job is None:
        return False
    await run_job(db, job, settings, stopping)
    return True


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
    maintenance = asyncio.create_task(maintenance_loop(db, stopping, settings.maintenance_interval))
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
        stopping.set()
        await maintenance
        await client.close()
        log.info("worker %s stopped", settings.worker_id)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(main())
