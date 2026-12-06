"""Weighted fair tenant selection: start-time fair queueing (algorithm and invariants in
DECISIONS.md). One pool document holds global virtual time V and every tenant's state, so a
charge reads and writes them in one atomic update."""

import logging
from typing import Any

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.services.claim import ClaimedJob, claim_one, is_run_for

DEFAULT_POOL = "default"

log = logging.getLogger("taskqueue.fairness")


def _entry(tenant_id: str) -> dict[str, Any]:
    # $getField/$setField with a literal name: tenant ids never become field paths.
    return {"$getField": {"field": {"$literal": tenant_id}, "input": "$tenants"}}


def _field(tenant_id: str, name: str) -> dict[str, Any]:
    return {"$getField": {"field": name, "input": _entry(tenant_id)}}


def _put(tenant_id: str, value: Any) -> dict[str, Any]:
    return {
        "$setField": {
            "field": {"$literal": tenant_id},
            "input": {"$ifNull": ["$tenants", {}]},
            "value": value,
        }
    }


async def register_tenant(db: Db, tenant_id: str, weight: int, pool: str = DEFAULT_POOL) -> None:
    """Idempotent. A new tenant starts idle at the current V; re-registering keeps its state."""
    state = {
        "weight": weight,
        "vtime": {"$ifNull": [_field(tenant_id, "vtime"), "$V"]},
        "backlogged": {"$ifNull": [_field(tenant_id, "backlogged"), False]},
    }
    await db.fair_state.update_one(
        {"_id": pool},
        [{"$set": {"V": {"$ifNull": ["$V", 0.0]}}}, {"$set": {"tenants": _put(tenant_id, state)}}],
        upsert=True,
    )


def start_tag(state: dict[str, Any], v: float) -> float:
    """A backlogged tenant continues from its own finish tag; a returning one restarts at V."""
    vtime: float = state["vtime"]
    return vtime if state["backlogged"] else max(vtime, v)


async def tenant_order(db: Db, pool: str = DEFAULT_POOL) -> list[tuple[str, bool]]:
    """(tenant, backlogged) by start tag; ties go to arriving tenants, then by id.

    A stale snapshot can only reorder one round: every charge uses the live document."""
    doc = await db.fair_state.find_one({"_id": pool})
    if doc is None:
        return []
    v: float = doc["V"]
    tenants: dict[str, dict[str, Any]] = doc["tenants"]
    # On equal tags an arriving tenant goes first: its tag floats at V, so it would otherwise tie
    # with (and lose to) the least-served backlogged tenant indefinitely.
    ordered = sorted(
        tenants, key=lambda t: (start_tag(tenants[t], v), bool(tenants[t]["backlogged"]), t)
    )
    return [(t, bool(tenants[t]["backlogged"])) for t in ordered]


async def charge(db: Db, tenant_id: str, pool: str = DEFAULT_POOL) -> None:
    vtime = _field(tenant_id, "vtime")
    weight = _field(tenant_id, "weight")
    # S = vtime if backlogged else max(vtime, V); vtime = S + 1/weight; backlogged = true;
    # V = max(V, min(S, least backlogged vtime)). One update on one document.
    await db.fair_state.update_one(
        {"_id": pool, "$expr": {"$eq": [{"$type": _entry(tenant_id)}, "object"]}},
        [
            {
                "$set": {
                    "_start": {
                        "$cond": [
                            _field(tenant_id, "backlogged"),
                            vtime,
                            {"$max": [vtime, "$V"]},
                        ]
                    }
                }
            },
            {
                "$set": {
                    "tenants": _put(
                        tenant_id,
                        {
                            "weight": weight,
                            "vtime": {"$add": ["$_start", {"$divide": [1, weight]}]},
                            "backlogged": True,
                        },
                    ),
                }
            },
            # With serial claims S is already the least start tag, so V = max(V, S) as in classic
            # SFQ. Concurrent workers can charge a tenant ahead of one that is still backlogged;
            # the cap keeps V from overtaking it, so that tenant keeps its place.
            {"$set": {"V": {"$max": ["$V", {"$min": ["$_start", _least_backlogged_vtime()]}]}}},
            {"$unset": "_start"},
        ],
    )


def _least_backlogged_vtime() -> dict[str, Any]:
    backlogged = {
        "$filter": {
            "input": {"$objectToArray": "$tenants"},
            "as": "t",
            "cond": {"$eq": ["$$t.v.backlogged", True]},
        }
    }
    return {"$min": {"$map": {"input": backlogged, "as": "t", "in": "$$t.v.vtime"}}}


async def mark_idle(db: Db, tenant_id: str, pool: str = DEFAULT_POOL) -> None:
    """Records that the tenant had nothing eligible, so its next claim restarts at V."""
    entry = _entry(tenant_id)
    await db.fair_state.update_one(
        {"_id": pool, "$expr": {"$eq": [_field(tenant_id, "backlogged"), True]}},
        [{"$set": {"tenants": _put(tenant_id, {"$mergeObjects": [entry, {"backlogged": False}]})}}],
    )


async def claim_next(
    db: Db, worker_id: str, settings: Settings, pool: str = DEFAULT_POOL
) -> ClaimedJob | None:
    """Starts the next run, fairly across tenants. None means no tenant has an eligible job."""
    for tenant_id, backlogged in await tenant_order(db, pool):
        while True:
            doc = await claim_one(db, tenant_id, worker_id, settings)
            if doc is None:
                # Nothing eligible (empty, delayed-only or blocked-only): no charge, and the
                # tenant is no longer backlogged, so when it returns it cannot spend old credit.
                if backlogged:
                    await mark_idle(db, tenant_id, pool)
                break
            if is_run_for(doc, worker_id):
                # Charged only after the claim succeeded; a crash in between loses one charge.
                await charge(db, tenant_id, pool)
                return ClaimedJob.from_doc(doc)
            # The probe only settled an expired lease (retry/dead/cancel): not a run, no charge.
            log.info(
                "expired lease settled as %s job_id=%s tenant_id=%s worker_id=%s fence=%s",
                doc["status"],
                doc["_id"],
                tenant_id,
                worker_id,
                doc["fence"],
            )
    return None
