import httpx


async def test_missing_key_is_401(client: httpx.AsyncClient) -> None:
    r = await client.get("/jobs")
    assert r.status_code == 401
    assert r.json()["error"]["code"] == "unauthorized"


async def test_bad_key_is_401(client: httpx.AsyncClient) -> None:
    r = await client.get("/jobs", headers={"X-API-Key": "nope"})
    assert r.status_code == 401
    assert set(r.json()["error"]) == {"code", "message", "details"}
