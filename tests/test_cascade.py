import asyncio

import httpx
from bson import ObjectId

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.services.claim import ClaimedJob
from taskqueue.services.dag import repair_sweep
from taskqueue.services.fencing import complete, fail
from taskqueue.worker.runner import Outcome, run_job
from tests.helpers import claim_run, get

Tenant = tuple[str, dict[str, str]]


async def _workflow(
    client: httpx.AsyncClient, headers: dict[str, str], nodes: list[tuple[str, list[str], str]]
) -> dict[str, ObjectId]:
    body = {
        "jobs": [
            {"key": k, "type": "echo", "depends_on": d, "on_parent_failure": p} for k, d, p in nodes
        ]
    }
    r = await client.post("/workflows", json=body, headers=headers)
    assert r.status_code == 201, r.text
    return {k: ObjectId(v["id"]) for k, v in r.json()["jobs"].items()}


async def _kill(db: Db, tenant: str, settings: Settings) -> ObjectId:
    job = await claim_run(db, tenant, "W", settings)
    assert job is not None
    assert await fail(db, job, "boom", permanent=True, settings=settings)
    return job.id


async def test_cancel_cascades_through_diamond(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant
) -> None:
    _, headers = api_tenant
    ids = await _workflow(
        client,
        headers,
        [
            ("a", [], "cancel"),
            ("b", ["a"], "cancel"),
            ("c", ["a"], "cancel"),
            ("d", ["b", "c"], "cancel"),
        ],
    )
    assert (await client.post(f"/jobs/{ids['a']}/cancel", headers=headers)).status_code == 200
    await repair_sweep(db)

    docs = {k: await get(db, v) for k, v in ids.items()}
    assert all(d["status"] == "canceled" for d in docs.values())
    assert docs["b"]["canceled_by"] == docs["c"]["canceled_by"] == ids["a"]
    assert docs["d"]["canceled_by"] in (ids["b"], ids["c"])  # canceled once, by one causal parent
    assert all(d["propagated"] for d in docs.values())
    assert await repair_sweep(db) == 0


async def test_hold_waits_for_replay_and_success(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings
) -> None:
    tenant, headers = api_tenant
    ids = await _workflow(client, headers, [("a", [], "cancel"), ("h", ["a"], "hold")])
    await _kill(db, tenant, settings)
    await repair_sweep(db)
    assert (await get(db, ids["h"]))["status"] == "blocked"

    assert (await client.post(f"/dlq/{ids['a']}/replay", headers=headers)).status_code == 200
    await repair_sweep(db)
    assert (await get(db, ids["h"]))["status"] == "blocked"  # replayed, not yet succeeded
    job = await claim_run(db, tenant, "W", settings)
    assert job is not None and job.id == ids["a"]
    assert await complete(db, job, "ok")
    await repair_sweep(db)
    assert (await get(db, ids["h"]))["status"] == "pending"


async def test_continue_waits_for_every_parent(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings
) -> None:
    tenant, headers = api_tenant
    ids = await _workflow(
        client,
        headers,
        [("p1", [], "cancel"), ("p2", [], "cancel"), ("c", ["p1", "p2"], "continue")],
    )
    first = await _kill(db, tenant, settings)
    await repair_sweep(db)
    child = await get(db, ids["c"])
    assert child["status"] == "blocked" and child["parents_done"] == [first]

    await _kill(db, tenant, settings)
    await repair_sweep(db)
    child = await get(db, ids["c"])
    assert child["status"] == "pending"
    assert set(child["parents_done"]) == {ids["p1"], ids["p2"]}


async def test_mixed_policies_under_two_failed_parents(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings
) -> None:
    tenant, headers = api_tenant
    ids = await _workflow(
        client,
        headers,
        [
            ("p1", [], "cancel"),
            ("p2", [], "cancel"),
            ("x", ["p1", "p2"], "cancel"),
            ("y", ["x"], "continue"),
        ],
    )
    await _kill(db, tenant, settings)
    await _kill(db, tenant, settings)
    await repair_sweep(db)
    x = await get(db, ids["x"])
    assert x["status"] == "canceled" and x["canceled_by"] in (ids["p1"], ids["p2"])
    # y continues past its canceled parent.
    assert (await get(db, ids["y"]))["status"] == "pending"


async def test_running_descendant_gets_cancel_requested_and_worker_acks(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings
) -> None:
    tenant, headers = api_tenant
    ids = await _workflow(client, headers, [("p", [], "cancel"), ("c", ["p"], "cancel")])
    # Seed the anomaly: the child is already running under a valid lease and fence.
    await db.jobs.update_one(
        {"_id": ids["c"]},
        [
            {
                "$set": {
                    "status": "running",
                    "q": "ready",
                    "type": "sleep",
                    "payload": {"seconds": 30},
                    "worker_id": "W-child",
                    "fence": 1,
                    "attempts": 1,
                    "lease_until": {
                        "$dateAdd": {"startDate": "$$NOW", "unit": "second", "amount": 60}
                    },
                    "available_at": {
                        "$dateAdd": {"startDate": "$$NOW", "unit": "second", "amount": 60}
                    },
                }
            }
        ],
    )
    seeded = await get(db, ids["c"])
    await _kill(db, tenant, settings)  # the parent dies
    await repair_sweep(db)

    child = await get(db, ids["c"])
    assert child["status"] == "running" and child["cancel_requested"] is True
    assert child["canceled_by"] == ids["p"]
    assert (child["fence"], child["lease_until"]) == (seeded["fence"], seeded["lease_until"])

    # Its worker notices at the next heartbeat and acknowledges through the fenced write.
    fast = settings.model_copy(update={"lease_seconds": 0.6})
    outcome = await asyncio.wait_for(
        run_job(db, ClaimedJob.from_doc(child), fast, asyncio.Event()), 5
    )
    assert outcome == Outcome.CANCELED
    final = await get(db, ids["c"])
    assert final["status"] == "canceled" and final["fence"] == 1 and final["propagated"] is False
