"""Built-in job handlers. Handlers must be async; CPU-bound work belongs in asyncio.to_thread so
the heartbeat keeps running. A handler may run more than once, so its outside effects must be
idempotent (for example keyed by job id)."""

import asyncio
import random
from collections.abc import Awaitable, Callable
from typing import Any

Handler = Callable[[dict[str, Any]], Awaitable[Any]]


class PermanentError(Exception):
    """Raised by a handler to fail the job without further retries."""


async def echo(payload: dict[str, Any]) -> Any:
    return payload


async def sleep(payload: dict[str, Any]) -> Any:
    seconds = float(payload.get("seconds", 1))
    await asyncio.sleep(seconds)
    return {"slept": seconds}


async def fail(payload: dict[str, Any]) -> Any:
    message = str(payload.get("message", "requested failure"))
    if payload.get("permanent"):
        raise PermanentError(message)
    raise RuntimeError(message)


async def flaky(payload: dict[str, Any]) -> Any:
    if random.random() < float(payload.get("p", 0.5)):
        raise RuntimeError("flaky failure")
    return {"ok": True}


HANDLERS: dict[str, Handler] = {"echo": echo, "sleep": sleep, "fail": fail, "flaky": flaky}


def resolve(job_type: str) -> Handler:
    handler = HANDLERS.get(job_type)
    if handler is not None:
        return handler

    async def unknown(_: dict[str, Any]) -> Any:
        raise PermanentError(f"no handler for job type {job_type!r}")

    return unknown
