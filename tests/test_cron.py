import asyncio
from datetime import timedelta
from typing import Any

import httpx
from bson import ObjectId

from taskqueue.core.clock import db_now
from taskqueue.core.config import Settings
from taskqueue.core.db import Db, connect
from taskqueue.domain.schemas import JobCreate
from taskqueue.services.jobs import new_job_doc
from taskqueue.services.schedules import fire_due

Tenant = tuple[str, dict[str, str]]


async def _schedule(client: httpx.AsyncClient, headers: dict[str, str]) -> ObjectId:
    body = {"cron": "* * * * *", "job": {"type": "echo", "payload": {"cron": True}}}
    r = await client.post("/schedules", json=body, headers=headers)
    assert r.status_code == 201, r.text
    return ObjectId(r.json()["id"])


async def _due_at(db: Db, sched: ObjectId, minutes_ago: int) -> Any:
    now = await db_now(db)
    tick = (now - timedelta(minutes=minutes_ago)).replace(second=0, microsecond=0)
    await db.schedules.update_one({"_id": sched}, {"$set": {"next_run_at": tick}})
    return tick


async def test_concurrent_schedulers_create_one_job_per_tick(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings
) -> None:
    _, headers = api_tenant
    sched = await _schedule(client, headers)
    # Three schedulers with their own connection pools, as three worker processes would have.
    clients = [connect(settings) for _ in range(3)]
    try:
        for round_ in range(20):
            tick = await _due_at(db, sched, minutes_ago=round_ + 1)
            await asyncio.gather(*(fire_due(d) for _, d in clients))
            assert await db.jobs.count_documents({"schedule_id": sched, "tick": tick}) == 1
            assert (await db.schedules.find_one({"_id": sched}))["next_run_at"] > await db_now(db)
    finally:
        for c, _ in clients:
            await c.close()


async def test_crash_between_insert_and_advance(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant
) -> None:
    tenant, headers = api_tenant
    sched = await _schedule(client, headers)
    tick = await _due_at(db, sched, minutes_ago=1)
    # The crashed scheduler got as far as inserting the tick's job.
    job = new_job_doc(tenant, JobCreate(type="echo", run_at=tick), await db_now(db))
    await db.jobs.insert_one(job | {"schedule_id": sched, "tick": tick})

    assert await fire_due(db) == 0  # duplicate key: nothing new created...
    assert await db.jobs.count_documents({"schedule_id": sched}) == 1
    assert (await db.schedules.find_one({"_id": sched}))["next_run_at"] > tick  # ...but advanced


async def test_missed_ticks_make_one_catch_up_job(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant
) -> None:
    _, headers = api_tenant
    sched = await _schedule(client, headers)
    tick = await _due_at(db, sched, minutes_ago=10)  # ten ticks missed while "down"
    assert await fire_due(db) >= 1
    jobs = await db.jobs.find({"schedule_id": sched}).to_list(None)
    assert [j["tick"] for j in jobs] == [tick]
    assert (await db.schedules.find_one({"_id": sched}))["next_run_at"] > await db_now(db)
    assert await fire_due(db) == 0 or await db.jobs.count_documents({"schedule_id": sched}) == 1


async def test_schedule_validation_and_isolation(
    client: httpx.AsyncClient, api_tenant: Tenant, globex: dict[str, str]
) -> None:
    _, headers = api_tenant
    for bad in ("* * * *", "* * * * * *", "61 * * * *", "nonsense"):
        r = await client.post(
            "/schedules", json={"cron": bad, "job": {"type": "echo"}}, headers=headers
        )
        assert r.status_code == 422, bad
    sched = await _schedule(client, headers)
    assert str(sched) not in {
        s["id"] for s in (await client.get("/schedules", headers=globex)).json()
    }
    assert (await client.delete(f"/schedules/{sched}", headers=globex)).status_code == 404
    assert [s["id"] for s in (await client.get("/schedules", headers=headers)).json()] == [
        str(sched)
    ]
    assert (await client.delete(f"/schedules/{sched}", headers=headers)).status_code == 204
    assert (await client.get("/schedules", headers=headers)).json() == []
