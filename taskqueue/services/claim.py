from typing import Any

CLAIM_SORT = [("priority", -1), ("available_at", 1)]
CLAIM_INDEX = "claim_ready"


def claim_filter(tenant_id: str) -> dict[str, Any]:
    # $$NOW is folded to a constant and used as the available_at index bound (see DSA.md).
    return {"tenant_id": tenant_id, "q": "ready", "$expr": {"$lte": ["$available_at", "$$NOW"]}}
