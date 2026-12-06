from datetime import datetime
from typing import Any

from bson import ObjectId
from croniter import croniter
from pymongo.errors import DuplicateKeyError

from taskqueue.core.clock import db_now
from taskqueue.core.db import Db
from taskqueue.domain.schemas import JobCreate, ScheduleCreate, ScheduleOut
from taskqueue.services.jobs import new_job_doc, parse_id


class InvalidSchedule(Exception):
    pass


def next_after(cron: str, after: datetime) -> datetime:
    nxt: datetime = croniter(cron, after).get_next(datetime)
    return nxt


def _validate_cron(cron: str) -> None:
    if len(cron.split()) != 5 or not croniter.is_valid(cron):
        raise InvalidSchedule(f"not a five-field cron expression: {cron!r}")


def _out(doc: dict[str, Any]) -> ScheduleOut:
    return ScheduleOut(
        id=str(doc["_id"]),
        tenant_id=doc["tenant_id"],
        cron=doc["cron"],
        job=doc["template"],
        enabled=doc["enabled"],
        next_run_at=doc["next_run_at"],
        created_at=doc["created_at"],
    )


async def create_schedule(db: Db, tenant_id: str, body: ScheduleCreate) -> ScheduleOut:
    _validate_cron(body.cron)
    if body.job.depends_on:
        raise InvalidSchedule("schedule templates cannot have depends_on")
    now = await db_now(db)
    doc = {
        "_id": ObjectId(),
        "tenant_id": tenant_id,
        "cron": body.cron,
        "template": body.job.model_dump(mode="json", exclude={"run_at", "delay_seconds"}),
        "enabled": True,
        "next_run_at": next_after(body.cron, now),
        "created_at": now,
    }
    await db.schedules.insert_one(doc)
    return _out(doc)


async def list_schedules(db: Db, tenant_id: str) -> list[ScheduleOut]:
    return [_out(d) async for d in db.schedules.find({"tenant_id": tenant_id}).sort("_id", 1)]


async def delete_schedule(db: Db, tenant_id: str, raw_id: str) -> bool:
    oid = parse_id(raw_id)
    if oid is None:
        return False
    res = await db.schedules.delete_one({"_id": oid, "tenant_id": tenant_id})
    return res.deleted_count == 1


async def fire_due(db: Db, batch: int = 100) -> int:
    """Creates one job per due schedule tick; safe to run from every worker at once.

    Insert first, then advance with a compare-and-set. The unique (schedule_id, tick) index makes
    the insert happen once per tick no matter how many workers race, and a crash between the two
    steps only means the next pass hits the duplicate key and then advances.
    """
    now = await db_now(db)
    created = 0
    async for sched in db.schedules.find({"enabled": True, "next_run_at": {"$lte": now}}).limit(
        batch
    ):
        tick: datetime = sched["next_run_at"]
        body = JobCreate(**sched["template"], run_at=tick)
        job = new_job_doc(sched["tenant_id"], body, now) | {
            "schedule_id": sched["_id"],
            "tick": tick,
        }
        try:
            await db.jobs.insert_one(job)
            created += 1
        except DuplicateKeyError:
            pass  # this tick's job already exists: created by another worker or before a crash
        # next_after(now), not next_after(tick): missed ticks collapse into this one catch-up job.
        await db.schedules.update_one(
            {"_id": sched["_id"], "next_run_at": tick},
            {"$set": {"next_run_at": next_after(sched["cron"], now)}},
        )
    return created
