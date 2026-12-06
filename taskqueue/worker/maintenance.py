import asyncio
import logging
import random

from pymongo.errors import PyMongoError

from taskqueue.core.db import Db
from taskqueue.services.dag import repair_sweep
from taskqueue.services.schedules import fire_due

log = logging.getLogger("taskqueue.maintenance")


async def maintenance_loop(db: Db, stopping: asyncio.Event, interval: float) -> None:
    """Cron ticks and the propagation repair sweep. Runs in every worker; both are idempotent,
    so concurrent passes only repeat no-op work."""
    while not stopping.is_set():
        try:
            fired = await fire_due(db)
            swept = await repair_sweep(db)
            if fired or swept:
                log.info("maintenance: %d cron jobs created, %d jobs propagated", fired, swept)
        except PyMongoError as exc:
            log.warning("maintenance db error (%s); will retry", exc)
        try:
            async with asyncio.timeout(interval * random.uniform(0.5, 1.5)):
                await stopping.wait()
        except TimeoutError:
            pass
