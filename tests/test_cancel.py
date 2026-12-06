import asyncio

import httpx
from bson import ObjectId

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.services.fencing import Rejection, cancel_ack, classify_rejection, complete
from taskqueue.worker.runner import Outcome, run_job
from tests.helpers import claim_run, get

Tenant = tuple[str, dict[str, str]]


async def _post(client: httpx.AsyncClient, headers: dict[str, str], **body: object) -> str:
    r = await client.post("/jobs", json={"type": "echo", **body}, headers=headers)
    assert r.status_code == 201
    return str(r.json()["id"])


async def test_cancel_pending(client: httpx.AsyncClient, db: Db, api_tenant: Tenant) -> None:
    _, headers = api_tenant
    job_id = await _post(client, headers)
    r = await client.post(f"/jobs/{job_id}/cancel", headers=headers)
    assert r.status_code == 200
    assert r.json()["status"] == "canceled"
    assert (await get(db, ObjectId(job_id)))["q"] is None  # out of the claim index


async def test_cancel_running_stops_handler(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings
) -> None:
    tenant, headers = api_tenant
    fast = settings.model_copy(update={"lease_seconds": 0.6})
    job_id = await _post(client, headers, type="sleep", payload={"seconds": 30})
    job = await claim_run(db, tenant, "W", fast)
    assert job is not None
    run = asyncio.create_task(run_job(db, job, fast, asyncio.Event()))

    r = await client.post(f"/jobs/{job_id}/cancel", headers=headers)
    assert r.status_code == 202
    assert r.json()["cancel_requested"] is True

    # The next heartbeat sees the request; the 30s handler is interrupted, not awaited.
    assert await asyncio.wait_for(run, 5) == Outcome.CANCELED
    doc = await get(db, ObjectId(job_id))
    assert doc["status"] == "canceled" and doc["result"] is None


async def test_cancel_beats_late_success(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings
) -> None:
    tenant, headers = api_tenant
    job_id = await _post(client, headers)
    job = await claim_run(db, tenant, "W", settings)
    assert job is not None
    assert (await client.post(f"/jobs/{job_id}/cancel", headers=headers)).status_code == 202

    # The handler finished, but the cancel landed first: the success write must not match.
    assert await complete(db, job, {"late": True}) is False
    assert await classify_rejection(db, job) == Rejection.CANCEL_REQUESTED
    assert await cancel_ack(db, job) is True
    assert (await get(db, ObjectId(job_id)))["status"] == "canceled"


async def test_cancel_finished_is_409_and_unknown_is_404(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings
) -> None:
    tenant, headers = api_tenant
    job_id = await _post(client, headers)
    job = await claim_run(db, tenant, "W", settings)
    assert job is not None and await complete(db, job, "done")

    r = await client.post(f"/jobs/{job_id}/cancel", headers=headers)
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "conflict"
    r = await client.post(f"/jobs/{ObjectId()}/cancel", headers=headers)
    assert r.status_code == 404
