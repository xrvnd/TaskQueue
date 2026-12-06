import httpx

from taskqueue.core.clock import db_now
from taskqueue.core.db import Db


async def test_health_needs_no_key(client: httpx.AsyncClient) -> None:
    r = await client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


async def test_db_now_is_utc_aware(db: Db) -> None:
    assert (await db_now(db)).tzinfo is not None
