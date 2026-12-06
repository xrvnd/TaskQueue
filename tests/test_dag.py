import asyncio
from typing import Any

import httpx
import pytest
from bson import ObjectId

from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from taskqueue.domain.schemas import WorkflowCreate
from taskqueue.services import dag
from taskqueue.services.claim import ClaimedJob
from taskqueue.services.dag import create_workflow, find_cycle, repair_sweep, resolve_edge
from taskqueue.services.fencing import complete
from tests.helpers import claim_run, get, make_job

Tenant = tuple[str, dict[str, str]]


def _wf(*nodes: tuple[str, list[str]], **extra: Any) -> dict[str, Any]:
    return {"jobs": [{"key": k, "type": "echo", "depends_on": d, **extra} for k, d in nodes]}


async def test_workflow_creates_blocked_children_and_roots(
    client: httpx.AsyncClient, api_tenant: Tenant
) -> None:
    _, headers = api_tenant
    r = await client.post(
        "/workflows", json=_wf(("a", []), ("b", ["a"]), ("c", ["a", "b"])), headers=headers
    )
    assert r.status_code == 201
    jobs = r.json()["jobs"]
    assert jobs["a"]["status"] == "pending"
    assert jobs["b"]["status"] == jobs["c"]["status"] == "blocked"
    assert set(jobs["c"]["depends_on"]) == {jobs["a"]["id"], jobs["b"]["id"]}


async def test_workflow_validation_errors(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, globex: dict[str, str]
) -> None:
    tenant, headers = api_tenant
    foreign = (await client.post("/jobs", json={"type": "echo"}, headers=globex)).json()["id"]
    cases = {
        "too many": {"jobs": [{"key": f"k{i}", "type": "echo"} for i in range(501)]},
        "unknown key": _wf(("a", ["nope"])),
        "foreign parent": _wf(("a", [foreign])),
        "missing parent": _wf(("a", [str(ObjectId())])),
        "self": _wf(("a", ["a"])),
        "cycle": _wf(("a", ["c"]), ("b", ["a"]), ("c", ["b"]), ("d", [])),
    }
    for name, body in cases.items():
        r = await client.post("/workflows", json=body, headers=headers)
        assert r.status_code == 422, name
        assert r.json()["error"]["code"] == "validation_error", name
    self_msg = (await client.post("/workflows", json=cases["self"], headers=headers)).json()
    assert self_msg["error"]["message"] == "dependency cycle: a -> a"
    cyc = (await client.post("/workflows", json=cases["cycle"], headers=headers)).json()
    path = cyc["error"]["details"][0]["cycle"]
    assert path[0] == path[-1] and set(path) == {"a", "b", "c"}
    # Nothing was created by any rejected workflow.
    assert await db.jobs.count_documents({"tenant_id": tenant}) == 0


def test_find_cycle_returns_a_real_cycle() -> None:
    body = WorkflowCreate.model_validate(
        _wf(("a", []), ("b", ["a", "e"]), ("c", ["b"]), ("d", ["c"]), ("e", ["d"]))
    )
    cycle = find_cycle(body.jobs)
    assert cycle is not None
    deps = {n.key: set(n.depends_on) for n in body.jobs}
    assert all(cycle[i + 1] in deps[cycle[i]] for i in range(len(cycle) - 1))


async def test_workflow_is_all_or_nothing(
    client: httpx.AsyncClient, db: Db, api_tenant: Tenant, globex: dict[str, str]
) -> None:
    tenant, headers = api_tenant
    mine = (await client.post("/jobs", json={"type": "echo"}, headers=headers)).json()["id"]
    foreign = (await client.post("/jobs", json={"type": "echo"}, headers=globex)).json()["id"]
    # The own parent is touched inside the transaction before the foreign one is rejected.
    r = await client.post("/workflows", json=_wf(("a", [mine]), ("b", [foreign])), headers=headers)
    assert r.status_code == 422
    assert await db.jobs.count_documents({"tenant_id": tenant}) == 1  # only the parent
    assert "child_seq" not in await get(db, ObjectId(mine)), "transaction was not rolled back"


async def test_concurrent_parent_completion_never_strands_child(
    db: Db, tenant: str, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The missed-wakeup race: a sweep propagates the parent after it finished but before the
    workflow committed, so it cannot see the child. The child_seq touch must prevent a strand.

    The transaction is held open for 20ms after the touch so the race is actually hit; with the
    touch replaced by a plain read this test fails (see DECISIONS #25).
    """
    touch = dag._touch_parents

    async def slow_touch(*args: Any) -> int:
        matched = await touch(*args)
        await asyncio.sleep(0.02)
        return matched

    monkeypatch.setattr(dag, "_touch_parents", slow_touch)
    for _ in range(20):
        parent_id = await make_job(db, tenant)
        parent = await claim_run(db, tenant, "W", settings)
        assert parent is not None and parent.id == parent_id
        body = WorkflowCreate.model_validate(_wf(("child", [str(parent_id)])))
        created = asyncio.Event()

        async def finish_and_sweep(
            parent: ClaimedJob = parent, created: asyncio.Event = created
        ) -> None:
            assert await complete(db, parent, 1)
            while not created.is_set():
                await repair_sweep(db)

        async def create(
            body: WorkflowCreate = body, created: asyncio.Event = created
        ) -> dict[str, ObjectId]:
            try:
                return await create_workflow(db, tenant, body)
            finally:
                created.set()

        ids, _ = await asyncio.gather(create(), finish_and_sweep())
        await repair_sweep(db)
        child = await get(db, ids["child"])
        assert child["status"] == "pending", "child left blocked behind a finished parent"
        assert child["parents_done"] == [parent_id]
        await db.jobs.delete_one({"_id": ids["child"]})  # keep the tenant's claim queue clean


async def test_two_parents_unblock_child_exactly_once(db: Db, tenant: str) -> None:
    for _ in range(20):
        body = WorkflowCreate.model_validate(_wf(("p1", []), ("p2", []), ("c", ["p1", "p2"])))
        ids = await create_workflow(db, tenant, body)
        results = await asyncio.gather(
            resolve_edge(db, ids["c"], ids["p1"]), resolve_edge(db, ids["c"], ids["p2"])
        )
        assert sorted(results) == [False, True]
        child = await get(db, ids["c"])
        assert child["status"] == "pending" and set(child["parents_done"]) == {ids["p1"], ids["p2"]}
        # Repeating an edge is a no-op once the child is unblocked.
        assert await resolve_edge(db, ids["c"], ids["p1"]) is False


async def test_concurrent_parent_success_then_sweeps(
    db: Db, tenant: str, settings: Settings
) -> None:
    for _ in range(20):
        body = WorkflowCreate.model_validate(_wf(("p1", []), ("p2", []), ("c", ["p1", "p2"])))
        ids = await create_workflow(db, tenant, body)
        j1 = await claim_run(db, tenant, "W1", settings)
        j2 = await claim_run(db, tenant, "W2", settings)
        assert j1 and j2
        await asyncio.gather(complete(db, j1, 1), complete(db, j2, 2))
        await asyncio.gather(repair_sweep(db), repair_sweep(db), repair_sweep(db))
        child = await get(db, ids["c"])
        assert child["status"] == "pending"
        await db.jobs.delete_one({"_id": ids["c"]})


async def test_repair_sweep_recovers_crash_and_is_idempotent(
    db: Db, tenant: str, settings: Settings
) -> None:
    body = WorkflowCreate.model_validate(_wf(("p", []), ("c", ["p"])))
    ids = await create_workflow(db, tenant, body)
    parent = await claim_run(db, tenant, "W", settings)
    assert parent is not None
    # "Crash": the terminal write lands, nobody propagates it.
    assert await complete(db, parent, "ok")
    assert (await get(db, ids["c"]))["status"] == "blocked"
    assert (await get(db, ids["p"]))["propagated"] is False

    await asyncio.gather(repair_sweep(db), repair_sweep(db), repair_sweep(db))
    child = await get(db, ids["c"])
    assert child["status"] == "pending"
    assert (await get(db, ids["p"]))["propagated"] is True
    await repair_sweep(db)
    assert await get(db, ids["c"]) == child
