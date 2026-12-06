import httpx

Tenant = tuple[str, dict[str, str]]


async def test_other_tenant_sees_nothing(
    client: httpx.AsyncClient, api_tenant: Tenant, globex: dict[str, str]
) -> None:
    _, headers = api_tenant
    job_id = (await client.post("/jobs", json={"type": "echo"}, headers=headers)).json()["id"]

    assert (await client.get(f"/jobs/{job_id}", headers=globex)).status_code == 404
    assert (await client.post(f"/jobs/{job_id}/cancel", headers=globex)).status_code == 404
    listed = (await client.get("/jobs", headers=globex)).json()["items"]
    assert job_id not in {j["id"] for j in listed}
    # And the owner still sees it untouched.
    own = await client.get(f"/jobs/{job_id}", headers=headers)
    assert own.status_code == 200 and own.json()["status"] == "pending"
