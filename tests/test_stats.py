import httpx

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.services.fencing import complete
from tests.helpers import claim_run

Tenant = tuple[str, dict[str, str]]


async def test_stats_counts_by_status_for_own_tenant_only(
    client: httpx.AsyncClient,
    db: Db,
    api_tenant: Tenant,
    settings: Settings,
    globex: dict[str, str],
) -> None:
    tenant, headers = api_tenant
    ids = [
        (await client.post("/jobs", json={"type": "echo"}, headers=headers)).json()["id"]
        for _ in range(5)
    ]
    await client.post(f"/jobs/{ids[0]}/cancel", headers=headers)  # 1 canceled
    done = await claim_run(db, tenant, "W", settings)  # 1 succeeded
    assert done is not None and await complete(db, done, "ok")
    assert await claim_run(db, tenant, "W", settings) is not None  # 1 running; 2 stay pending

    globex_before = (await client.get("/stats", headers=globex)).json()
    r = await client.get("/stats", headers=headers)
    assert r.status_code == 200
    assert r.json() == {
        "tenant_id": tenant,
        "total": 5,
        "by_status": {
            "blocked": 0,
            "pending": 2,
            "running": 1,
            "succeeded": 1,
            "dead": 0,
            "canceled": 1,
        },
    }
    # Another tenant's numbers neither include these jobs nor change because of them.
    assert (await client.get("/stats", headers=globex)).json() == globex_before
    assert globex_before["tenant_id"] == "globex"
