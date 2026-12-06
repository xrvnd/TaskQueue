from datetime import UTC, datetime

from taskqueue.core.db import Db


async def db_now(db: Db) -> datetime:
    # The DB server clock is the only wall clock; worker clocks are never trusted.
    # `command` decodes with default codec options, so localTime comes back naive UTC.
    hello = await db.command("hello")
    local: datetime = hello["localTime"]
    return local.replace(tzinfo=UTC) if local.tzinfo is None else local
