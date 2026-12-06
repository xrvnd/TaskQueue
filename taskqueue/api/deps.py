import hashlib
from typing import Annotated

from fastapi import Depends, Header, Request

from taskqueue.api.errors import ApiError
from taskqueue.core.db import Db


def get_db(request: Request) -> Db:
    db: Db = request.app.state.db
    return db


async def current_tenant(
    db: Annotated[Db, Depends(get_db)],
    x_api_key: Annotated[str | None, Header()] = None,
) -> str:
    if not x_api_key:
        raise ApiError(401, "unauthorized", "missing X-API-Key")
    key_hash = hashlib.sha256(x_api_key.encode()).hexdigest()
    tenant = await db.tenants.find_one({"key_hash": key_hash}, {"_id": 1})
    if tenant is None:
        raise ApiError(401, "unauthorized", "invalid API key")
    return str(tenant["_id"])


TenantId = Annotated[str, Depends(current_tenant)]
DbDep = Annotated[Db, Depends(get_db)]
