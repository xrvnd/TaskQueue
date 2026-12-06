import hashlib
import uuid
from collections.abc import AsyncIterator

import httpx
import pytest
import pytest_asyncio

from taskqueue import seed
from taskqueue.api.app import create_app
from taskqueue.core.config import Settings, get_settings
from taskqueue.core.db import Db, connect
from taskqueue.services.fairness import DEFAULT_POOL, register_tenant


@pytest.fixture(scope="session")
def settings() -> Settings:
    return get_settings()


@pytest_asyncio.fixture(scope="session")
async def db(settings: Settings) -> AsyncIterator[Db]:
    client, database = connect(settings)
    await client.drop_database(settings.mongo_db)
    await seed.main()
    yield database
    await client.close()


@pytest_asyncio.fixture(scope="session")
async def client(db: Db) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app()
    app.state.db = db
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


@pytest.fixture
def tenant() -> str:
    """A fresh tenant id per test, so raw service-level tests never see each other's jobs."""
    return f"t-{uuid.uuid4().hex[:10]}"


@pytest.fixture
def acme(settings: Settings) -> dict[str, str]:
    return {"X-API-Key": settings.seed_key_acme}


@pytest.fixture
def globex(settings: Settings) -> dict[str, str]:
    return {"X-API-Key": settings.seed_key_globex}


@pytest_asyncio.fixture
async def api_tenant(db: Db, tenant: str) -> tuple[str, dict[str, str]]:
    """A fresh tenant with its own API key. It has no fairness doc, so no worker ever probes it."""
    key = f"key-{tenant}"
    await db.tenants.insert_one(
        {
            "_id": tenant,
            "name": tenant,
            "key_hash": hashlib.sha256(key.encode()).hexdigest(),
            "weight": 1,
        }
    )
    return tenant, {"X-API-Key": key}


@pytest_asyncio.fixture
async def worker_tenant(db: Db, tenant: str) -> AsyncIterator[str]:
    """A tenant real worker processes will serve: workers only probe tenants with a fairness doc."""
    await register_tenant(db, tenant, 1)
    yield tenant
    await db.fair_state.update_one(
        {"_id": DEFAULT_POOL},
        [
            {
                "$set": {
                    "tenants": {"$unsetField": {"field": {"$literal": tenant}, "input": "$tenants"}}
                }
            }
        ],
    )
