import asyncio

import httpx

from taskqueue.core.db import Db

Tenant = tuple[str, dict[str, str]]


async def test_concurrent_same_key_creates_one_job(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant
) -> None:
    tenant, headers = api_tenant
    headers = headers | {"Idempotency-Key": "order-42"}
    responses = await asyncio.gather(
        *(client.post("/jobs", json={"type": "echo"}, headers=headers) for _ in range(20))
    )
    codes = sorted(r.status_code for r in responses)
    assert codes == [200] * 19 + [201]
    assert len({r.json()["id"] for r in responses}) == 1
    assert await db.jobs.count_documents({"tenant_id": tenant, "idempotency_key": "order-42"}) == 1


async def test_same_key_in_another_tenant_is_independent(
    client: httpx.AsyncClient, api_tenant: Tenant, acme: dict[str, str]
) -> None:
    _, headers = api_tenant
    key = {"Idempotency-Key": "shared-key"}
    mine = await client.post("/jobs", json={"type": "echo"}, headers=headers | key)
    theirs = await client.post("/jobs", json={"type": "echo"}, headers=acme | key)
    assert mine.status_code == theirs.status_code == 201
    assert mine.json()["id"] != theirs.json()["id"]
