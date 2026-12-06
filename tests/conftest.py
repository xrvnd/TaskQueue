from collections.abc import AsyncIterator

import httpx
import pytest_asyncio

from taskqueue.api.app import create_app
from taskqueue.core.config import get_settings
from taskqueue.core.db import Db, connect


@pytest_asyncio.fixture(scope="session")
async def db() -> AsyncIterator[Db]:
    client, database = connect(get_settings())
    yield database
    await client.close()


@pytest_asyncio.fixture(scope="session")
async def client(db: Db) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app()
    app.state.db = db
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c
