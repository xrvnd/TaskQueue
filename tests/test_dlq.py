import asyncio

import httpx
from bson import ObjectId

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.worker.runner import Outcome, run_job
from tests.helpers import claim_run, get, wait_until

Tenant = tuple[str, dict[str, str]]


async def _kill(db: Db, tenant: str, settings: Settings, runs: int) -> None:
    """Runs a failing job `runs` times through the real runner."""
    for _ in range(runs):
        job = await wait_until(lambda: claim_run(db, tenant, "W", settings), within=5)
        assert await run_job(db, job, settings, asyncio.Event()) == Outcome.FAILED


async def _dead_job(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings, max_attempts: int
) -> str:
    tenant, headers = api_tenant
    body = {"type": "fail", "payload": {"message": "poison"}, "max_attempts": max_attempts}
    job_id = str((await client.post("/jobs", json=body, headers=headers)).json()["id"])
    await _kill(db, tenant, settings, max_attempts)
    assert (await get(db, ObjectId(job_id)))["status"] == "dead"
    return job_id


async def test_dlq_list_and_replay_once(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings
) -> None:
    tenant, headers = api_tenant
    job_id = await _dead_job(client, db, api_tenant, settings, max_attempts=2)

    listed = (await client.get("/dlq", headers=headers)).json()["items"]
    assert [j["id"] for j in listed] == [job_id]

    r = await client.post(f"/dlq/{job_id}/replay", headers=headers)
    assert r.status_code == 200
    body = r.json()
    assert (body["status"], body["attempts"], body["fence"]) == ("pending", 0, 2)
    assert [e["attempt"] for e in body["errors"]] == [1, 2]  # history kept

    again = await client.post(f"/dlq/{job_id}/replay", headers=headers)
    assert again.status_code == 409
    assert (await client.get("/dlq", headers=headers)).json()["items"] == []

    # The fencing counter keeps growing across the replay.
    rerun = await claim_run(db, tenant, "W", settings)
    assert rerun is not None and (rerun.fence, rerun.attempts) == (3, 1)


async def test_concurrent_replays_exactly_one_wins(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings
) -> None:
    _, headers = api_tenant
    job_id = await _dead_job(client, db, api_tenant, settings, max_attempts=1)
    responses = await asyncio.gather(
        *(client.post(f"/dlq/{job_id}/replay", headers=headers) for _ in range(20))
    )
    assert sorted(r.status_code for r in responses) == [200] + [409] * 19
    doc = await get(db, ObjectId(job_id))
    assert (doc["status"], doc["attempts"]) == ("pending", 0)


async def test_dlq_and_replay_are_tenant_isolated(
    client: httpx.AsyncClient,
    db: Db,
    api_tenant: Tenant,
    settings: Settings,
    globex: dict[str, str],
) -> None:
    _, headers = api_tenant
    job_id = await _dead_job(client, db, api_tenant, settings, max_attempts=1)
    theirs = (await client.get("/dlq", headers=globex)).json()["items"]
    assert job_id not in {j["id"] for j in theirs}
    assert (await client.post(f"/dlq/{job_id}/replay", headers=globex)).status_code == 404
    assert (await get(db, ObjectId(job_id)))["status"] == "dead"


async def test_error_history_keeps_last_ten(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, settings: Settings
) -> None:
    tenant, headers = api_tenant
    fast = settings.model_copy(update={"backoff_base": 0.01, "backoff_cap": 0.02})
    job_id = await _dead_job(client, db, api_tenant, fast, max_attempts=10)
    assert (await client.post(f"/dlq/{job_id}/replay", headers=headers)).status_code == 200
    await _kill(db, tenant, fast, 3)

    errors = (await get(db, ObjectId(job_id)))["errors"]
    assert len(errors) == 10
    # Oldest three of the first round dropped; the replayed round's attempts 1..3 are newest.
    assert [e["attempt"] for e in errors] == [4, 5, 6, 7, 8, 9, 10, 1, 2, 3]
    assert all({"at", "worker_id", "attempt", "message"} <= e.keys() for e in errors)
