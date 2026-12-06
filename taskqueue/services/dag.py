"""Workflow creation (validation, Kahn's topological check, one transaction) and dependency
resolution (the resolve-edge pipeline and failure propagation used by the repair sweep)."""

from collections import deque
from typing import Any

from bson import ObjectId
from pymongo.asynchronous.client_session import AsyncClientSession

from taskqueue.core.clock import db_now
from taskqueue.core.db import Db
from taskqueue.domain.enums import FailurePolicy, JobStatus
from taskqueue.domain.schemas import WorkflowCreate, WorkflowNode
from taskqueue.services.jobs import new_job_doc, parse_id


class WorkflowError(Exception):
    def __init__(self, message: str, details: list[Any] | None = None):
        super().__init__(message)
        self.message = message
        self.details = details or []


def find_cycle(nodes: list[WorkflowNode]) -> list[str] | None:
    """Kahn's algorithm over the local edges, O(V + E). If some nodes are never freed, they
    contain a cycle: a coloured DFS over just those nodes returns one, as a key path."""
    local = {n.key for n in nodes}
    parents = {n.key: [p for p in n.depends_on if p in local] for n in nodes}
    children: dict[str, list[str]] = {k: [] for k in local}
    indegree = {k: len(ps) for k, ps in parents.items()}
    for key, ps in parents.items():
        for p in ps:
            children[p].append(key)
    ready = deque(k for k, d in indegree.items() if d == 0)
    freed = 0
    while ready:
        key = ready.popleft()
        freed += 1
        for child in children[key]:
            indegree[child] -= 1
            if indegree[child] == 0:
                ready.append(child)
    if freed == len(local):
        return None

    stuck = {k for k, d in indegree.items() if d > 0}
    colour: dict[str, int] = {}  # 1 = on the current path, 2 = done
    path: list[str] = []

    def dfs(key: str) -> list[str] | None:
        colour[key] = 1
        path.append(key)
        for p in parents[key]:
            if p not in stuck:
                continue
            if colour.get(p) == 1:
                return path[path.index(p) :] + [p]
            if p not in colour and (found := dfs(p)):
                return found
        path.pop()
        colour[key] = 2
        return None

    for key in sorted(stuck):
        if key not in colour and (found := dfs(key)):
            return found
    raise AssertionError("Kahn left nodes unfreed but no cycle was found")


def _validate(body: WorkflowCreate) -> dict[str, ObjectId]:
    """Checks keys and references; returns the external parent ids referenced by key text."""
    keys = [n.key for n in body.jobs]
    if len(set(keys)) != len(keys):
        raise WorkflowError("duplicate job keys")
    local = set(keys)
    external: dict[str, ObjectId] = {}
    for node in body.jobs:
        for ref in node.depends_on:
            if ref in local:
                continue
            oid = parse_id(ref)
            if oid is None:
                raise WorkflowError(f"job {node.key!r} depends on unknown key {ref!r}")
            external[ref] = oid
    cycle = find_cycle(body.jobs)
    if cycle is not None:
        raise WorkflowError("dependency cycle: " + " -> ".join(cycle), [{"cycle": cycle}])
    return external


async def _touch_parents(
    db: Db, session: AsyncClientSession, tenant_id: str, parent_ids: list[ObjectId]
) -> int:
    """Writes each external parent inside the transaction; returns how many matched."""
    res = await db.jobs.update_many(
        {"_id": {"$in": parent_ids}, "tenant_id": tenant_id},
        {"$inc": {"child_seq": 1}},
        session=session,
    )
    return res.matched_count


async def create_workflow(
    db: Db, tenant_id: str, body: WorkflowCreate, idempotency_key: str | None = None
) -> dict[str, ObjectId]:
    """Creates every job or none. Returns key -> job id.

    `idempotency_key` is only for the single-job path (POST /jobs with depends_on); a duplicate
    raises DuplicateKeyError out of the transaction, which then has created nothing.
    """
    if idempotency_key is not None and len(body.jobs) != 1:
        raise ValueError("idempotency_key applies to single-job workflows only")
    external = _validate(body)
    ids = {n.key: ObjectId() for n in body.jobs}

    async def txn(session: AsyncClientSession) -> None:
        now = await db_now(db)
        parent_ids = list(set(external.values()))
        # Touch each external parent first. This write puts the parent in the transaction's write
        # set: a concurrent completion of that parent either commits before it (then the touch
        # hits a write conflict, the whole transaction retries and re-reads the parent as
        # finished) or waits until we commit (then the sweep that propagates it sees our children).
        if await _touch_parents(db, session, tenant_id, parent_ids) != len(parent_ids):
            raise WorkflowError("depends on a job that does not exist in this tenant")
        status = {
            d["_id"]: d["status"]
            async for d in db.jobs.find(
                {"_id": {"$in": parent_ids}}, {"status": 1}, session=session
            )
        }
        docs = []
        for node in body.jobs:
            doc = new_job_doc(tenant_id, node, now)
            if idempotency_key is not None:
                doc["idempotency_key"] = idempotency_key
            deps = [ids[r] if r in ids else external[r] for r in node.depends_on]
            done = []
            canceled_by = None
            for parent in (external[r] for r in node.depends_on if r in external):
                st = status[parent]
                if st == JobStatus.SUCCEEDED or (
                    st in (JobStatus.DEAD, JobStatus.CANCELED)
                    and node.on_parent_failure == FailurePolicy.CONTINUE
                ):
                    done.append(parent)
                elif st in (JobStatus.DEAD, JobStatus.CANCELED) and (
                    node.on_parent_failure == FailurePolicy.CANCEL and canceled_by is None
                ):
                    canceled_by = parent
            doc |= {"_id": ids[node.key], "depends_on": deps, "parents_done": done}
            if canceled_by is not None:
                # Born canceled; propagated:false lets the sweep cascade to its own children.
                doc |= {
                    "status": JobStatus.CANCELED,
                    "q": None,
                    "canceled_by": canceled_by,
                    "propagated": False,
                }
            elif not set(deps) <= set(done):
                doc |= {"status": JobStatus.BLOCKED, "q": None}
            docs.append(doc)
        if len(docs) == 1:
            # insert_one so a duplicate idempotency key surfaces as DuplicateKeyError.
            await db.jobs.insert_one(docs[0], session=session)
        else:
            await db.jobs.insert_many(docs, session=session)

    async with db.client.start_session() as session:
        # with_transaction retries the callback on TransientTransactionError (write conflicts)
        # and retries the commit on UnknownTransactionCommitResult.
        await session.with_transaction(txn)
    return ids


async def resolve_edge(db: Db, child: ObjectId, parent: ObjectId) -> bool:
    """Marks one dependency satisfied; returns True if this call unblocked the child.

    Record-and-check is one update on a blocked child, so concurrent parents can never both
    unblock it, and repeating it is harmless.
    """
    all_done = {"$setIsSubset": ["$depends_on", "$parents_done"]}
    doc = await db.jobs.find_one_and_update(
        {"_id": child, "status": JobStatus.BLOCKED, "depends_on": parent},
        [
            {"$set": {"parents_done": {"$setUnion": ["$parents_done", [parent]]}}},
            {
                "$set": {
                    "status": {"$cond": [all_done, JobStatus.PENDING, JobStatus.BLOCKED]},
                    "q": {"$cond": [all_done, "ready", None]},
                    # Its own run_at still applies: the claim filter waits for available_at.
                    "available_at": {"$cond": [all_done, "$run_at", "$available_at"]},
                    "updated_at": "$$NOW",
                }
            },
        ],
        projection={"status": 1},
        return_document=True,
    )
    return doc is not None and doc["status"] == JobStatus.PENDING


async def _cancel_child(db: Db, child: ObjectId, parent: ObjectId) -> bool:
    res = await db.jobs.update_one(
        {"_id": child, "status": JobStatus.BLOCKED},
        [
            {
                "$set": {
                    "status": JobStatus.CANCELED,
                    "q": None,
                    "canceled_by": parent,
                    "propagated": False,
                    "updated_at": "$$NOW",
                }
            }
        ],
    )
    return res.modified_count == 1


async def _request_cancel(db: Db, child: ObjectId, parent: ObjectId) -> None:
    """Defensive path for a running descendant: never touch its status, fence or lease. Its
    worker sees the flag at the next heartbeat and acknowledges with the fenced cancel-ack (or the
    claim pass cancels it if that worker is gone)."""
    await db.jobs.update_one(
        {"_id": child, "status": JobStatus.RUNNING},
        {"$set": {"cancel_requested": True, "canceled_by": parent}},
    )


async def propagate(db: Db, start: dict[str, Any]) -> int:
    """BFS from one terminal job; returns how many jobs it finished propagating.

    `visited` only stops a job from being *traversed* twice. Every incoming edge of a child is
    still handled by its own parent, so a child with two failed `continue` parents gets both.
    """
    queue = deque([(start["_id"], start["status"])])
    visited = {start["_id"]}
    finished = 0
    while queue:
        job_id, status = queue.popleft()
        async for child in db.jobs.find(
            {"depends_on": job_id, "status": {"$in": [JobStatus.BLOCKED, JobStatus.RUNNING]}},
            {"on_parent_failure": 1, "status": 1},
        ):
            if child["status"] == JobStatus.RUNNING:
                # Should not happen (a child runs only after every parent is satisfied), but if
                # it does, `cancel` must still stop it, through its own worker.
                if (
                    status != JobStatus.SUCCEEDED
                    and child["on_parent_failure"] == FailurePolicy.CANCEL
                ):
                    await _request_cancel(db, child["_id"], job_id)
                continue
            if status == JobStatus.SUCCEEDED:
                await resolve_edge(db, child["_id"], job_id)
            elif child["on_parent_failure"] == FailurePolicy.CONTINUE:
                await resolve_edge(db, child["_id"], job_id)
            elif child["on_parent_failure"] == FailurePolicy.CANCEL:
                if await _cancel_child(db, child["_id"], job_id) and child["_id"] not in visited:
                    visited.add(child["_id"])
                    queue.append((child["_id"], JobStatus.CANCELED))
            # hold: stays blocked until the parent is replayed and succeeds.
        # Only if it is still in the state we propagated (a replay may have moved it on).
        res = await db.jobs.update_one(
            {"_id": job_id, "status": status, "propagated": False},
            {"$set": {"propagated": True}},
        )
        finished += res.modified_count
    return finished


async def repair_sweep(db: Db, batch: int = 200) -> int:
    """Propagates terminal jobs whose propagation has not finished (crash or not yet swept).
    Idempotent and safe to run from every worker at once."""
    count = 0
    async for job in (
        db.jobs.find(
            {
                "propagated": False,
                "status": {"$in": [JobStatus.SUCCEEDED, JobStatus.DEAD, JobStatus.CANCELED]},
            },
            {"status": 1},
        )
        .sort("updated_at", 1)
        .limit(batch)
    ):
        count += await propagate(db, job)
    return count
