import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, MutableMapping
from enum import StrEnum
from typing import Any

from pymongo.errors import ConnectionFailure

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.domain.enums import JobStatus
from taskqueue.services.claim import ClaimedJob
from taskqueue.services.fencing import (
    Rejection,
    cancel_ack,
    classify_rejection,
    complete,
    fail,
    heartbeat,
    release,
)
from taskqueue.worker.handlers import PermanentError, resolve

_log = logging.getLogger("taskqueue.worker")


class Outcome(StrEnum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELED = "canceled"
    RELEASED = "released"
    DISCARDED = "discarded"


class _Signal(StrEnum):
    LEASE_LOST = "lease_lost"
    CANCEL = "cancel"


class JobLog(logging.LoggerAdapter[logging.Logger]):
    """Appends job_id, tenant_id, worker_id and fence to every line about a job."""

    def __init__(self, job: ClaimedJob) -> None:
        super().__init__(_log)
        self._ctx = (
            f"job_id={job.id} tenant_id={job.tenant_id} worker_id={job.worker_id} fence={job.fence}"
        )

    def process(self, msg: Any, kwargs: MutableMapping[str, Any]) -> tuple[Any, Any]:
        return f"{msg} {self._ctx}", kwargs


async def _keep_lease(db: Db, job: ClaimedJob, settings: Settings) -> _Signal:
    interval = settings.lease_seconds / 3
    renewed = time.monotonic()
    while True:
        await asyncio.sleep(interval)
        sent = time.monotonic()
        try:
            async with asyncio.timeout(interval):
                doc = await heartbeat(db, job, settings)
        except (ConnectionFailure, TimeoutError):
            # Can't reach the DB: assume the lease is gone once a full lease has passed locally
            # since the last renewal was sent (monotonic, never the wall clock).
            if time.monotonic() - renewed >= settings.lease_seconds:
                return _Signal.LEASE_LOST
            continue
        if doc is None:
            return _Signal.LEASE_LOST
        renewed = sent
        if doc["cancel_requested"]:
            return _Signal.CANCEL


async def _shutdown_grace_over(stopping: asyncio.Event, grace: float) -> None:
    await stopping.wait()
    await asyncio.sleep(grace)


async def _write[T](write: Callable[[], Awaitable[T]], settings: Settings) -> T:
    """Retries a fenced write through DB blips. Safe to repeat: a duplicate cannot match twice."""
    deadline = time.monotonic() + settings.lease_seconds
    delay = 0.1
    while True:
        try:
            return await write()
        except ConnectionFailure:
            if time.monotonic() > deadline:
                raise
            await asyncio.sleep(delay)
            delay = min(delay * 2, 2.0)


async def _settle_rejection(db: Db, job: ClaimedJob, log: JobLog, settings: Settings) -> Outcome:
    reason = await classify_rejection(db, job)
    if reason == Rejection.CANCEL_REQUESTED and await _write(lambda: cancel_ack(db, job), settings):
        log.info("cancel acknowledged after rejected write")
        return Outcome.CANCELED
    log.warning("write rejected (%s); result discarded", reason)
    return Outcome.DISCARDED


async def _finish(
    db: Db, job: ClaimedJob, work: "asyncio.Task[Any]", log: JobLog, settings: Settings
) -> Outcome:
    exc = work.exception()
    if exc is None:
        if await _write(lambda: complete(db, job, work.result()), settings):
            log.info("succeeded")
            return Outcome.SUCCEEDED
        return await _settle_rejection(db, job, log, settings)
    if isinstance(exc, TimeoutError):
        message, permanent = f"timed out after {job.timeout_seconds}s", False
    else:
        message, permanent = f"{type(exc).__name__}: {exc}", isinstance(exc, PermanentError)
    if await _write(lambda: fail(db, job, message, permanent, settings), settings):
        log.info("failed: %s", message)
        return Outcome.FAILED
    return await _settle_rejection(db, job, log, settings)


async def run_job(db: Db, job: ClaimedJob, settings: Settings, stopping: asyncio.Event) -> Outcome:
    log = JobLog(job)
    log.info("started attempt %d/%d", job.attempts, job.max_attempts)
    handler = resolve(job.type)
    work = asyncio.create_task(asyncio.wait_for(handler(job.payload), job.timeout_seconds))
    watch = asyncio.create_task(_keep_lease(db, job, settings))
    grace = asyncio.create_task(_shutdown_grace_over(stopping, settings.shutdown_grace))
    tasks = (work, watch, grace)
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        # Never leave a task behind: cancel whatever is still running and wait for it to end.
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    # A finished handler wins even if a signal landed at the same moment: the fenced write decides.
    if work.done() and not work.cancelled():
        return await _finish(db, job, work, log, settings)
    if watch.done() and not watch.cancelled():
        if watch.result() == _Signal.CANCEL and await _write(lambda: cancel_ack(db, job), settings):
            log.info("canceled on request")
            return Outcome.CANCELED
        log.warning("lease lost; handler stopped, result discarded")
        return Outcome.DISCARDED
    status = await _write(lambda: release(db, job), settings)
    if status == JobStatus.PENDING:
        log.info("released on shutdown")
        return Outcome.RELEASED
    if status == JobStatus.DEAD:
        log.info("dead on shutdown: no attempts left")
        return Outcome.FAILED
    return await _settle_rejection(db, job, log, settings)
