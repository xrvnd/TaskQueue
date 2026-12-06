import asyncio

import httpx
from bson import ObjectId

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.services.dag import repair_sweep
from taskqueue.services.fencing import complete, fail
from tests.helpers import claim_run, get

Tenant = tuple[str, dict[str, str]]


async def _post(
    client: httpx.AsyncClient, headers: dict[str, str], **body: object
) -> httpx.Response:
    return await client.post("/jobs", json={"type": "echo", **body}, headers=headers)


async def _finish_parent(db: Db, tenant: str, settings: Settings, *, ok: bool) -> None:
    job = await claim_run(db, tenant, "W", settings)
    assert job is not None
    if ok:
        assert await complete(db, job, "ok")
    else:
        assert await fail(db, job, "boom", permanent=True, settings=settings)
    await repair_sweep(db)


async def test_job_blocked_until_parent_succeeds(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings
) -> None:
    tenant, headers = api_tenant
    parent = (await _post(client, headers)).json()["id"]
    r = await _post(client, headers, depends_on=[parent])
    assert r.status_code == 201
    child = r.json()
    assert child["status"] == "blocked" and child["depends_on"] == [parent]

    await _finish_parent(db, tenant, settings, ok=True)
    assert (await get(db, ObjectId(child["id"])))["status"] == "pending"


async def test_unknown_and_foreign_parents_are_422(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, globex: dict[str, str]
) -> None:
    tenant, headers = api_tenant
    foreign = (await _post(client, globex)).json()["id"]
    for parents in ([str(ObjectId())], [foreign], ["not-an-id"]):
        r = await _post(client, headers, depends_on=parents)
        assert r.status_code == 422, parents
        assert r.json()["error"]["code"] == "validation_error"
    assert await db.jobs.count_documents({"tenant_id": tenant}) == 0


async def test_failure_policies(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings
) -> None:
    tenant, headers = api_tenant
    parent = (await _post(client, headers)).json()["id"]
    kids = {
        p: (await _post(client, headers, depends_on=[parent], on_parent_failure=p)).json()["id"]
        for p in ("cancel", "hold", "continue")
    }
    await _finish_parent(db, tenant, settings, ok=False)

    cancel = await get(db, ObjectId(kids["cancel"]))
    assert cancel["status"] == "canceled" and cancel["canceled_by"] == ObjectId(parent)
    assert (await get(db, ObjectId(kids["hold"])))["status"] == "blocked"
    assert (await get(db, ObjectId(kids["continue"])))["status"] == "pending"

    # hold resumes once the parent is replayed and succeeds.
    assert (await client.post(f"/dlq/{parent}/replay", headers=headers)).status_code == 200
    # The continue child is already runnable and older than the replay, so it may come first.
    while (job := await claim_run(db, tenant, "W", settings)) is not None:
        assert await complete(db, job, "ok")
    await repair_sweep(db)
    assert (await get(db, ObjectId(kids["hold"])))["status"] == "pending"


async def test_idempotency_with_dependencies(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant
) -> None:
    tenant, headers = api_tenant
    parent = (await _post(client, headers)).json()["id"]
    keyed = headers | {"Idempotency-Key": "dep-1"}
    responses = await asyncio.gather(
        *(_post(client, keyed, depends_on=[parent]) for _ in range(20))
    )
    assert sorted(r.status_code for r in responses) == [200] * 19 + [201]
    assert len({r.json()["id"] for r in responses}) == 1
    assert await db.jobs.count_documents({"tenant_id": tenant, "idempotency_key": "dep-1"}) == 1
    assert (await get(db, ObjectId(parent)))["child_seq"] >= 1
