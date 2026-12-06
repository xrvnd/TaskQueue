# Architecture

MongoDB (single-node replica set) is the only shared state. The API and workers are stateless processes.

```
Client ──X-API-Key──► api ──► MongoDB rs0 ◄── worker-1 ┐
                               tenants         worker-2 ├ claim · heartbeat · finalize · propagate
                               jobs            worker-3 ┘ maintenance: cron tick + propagation sweep
                               fair_state
                               schedules       seed (once)
```

| Component | Responsibility |
|---|---|
| `api` | Auth, validation, job CRUD (workflows, schedules, DLQ, cancel, stats arrive in later phases) |
| `seed` | Idempotent upsert of 3 demo tenants (weights 1/1/3) and fairness docs |
| `mongo` | Only shared state; replica set enables transactions |
| `worker-1..3` | Claim, execute with heartbeat, fenced finalize (`python -m taskqueue.worker`, `WORKER_ID` per service). Each also runs the maintenance loop: cron ticks + propagation repair sweep (no separate scheduler service) |

## Time sources

| "Now" used for | Source |
|---|---|
| Lease start/end, retry `available_at`, error timestamps | `$$NOW` inside pipeline updates |
| Claim filter `available_at <= now` | `$$NOW` via `$expr` if explain shows IXSCAN, else `hello.localTime` literal |
| `run_at` from `delay_seconds`, cron due checks, `created_at` | `db_now()` = `hello.localTime` |
| "Has my handler run too long?" | Worker `time.monotonic()` only |

Worker wall clocks are never used. A slightly stale DB time can only make a job eligible a little late, never early.

## Data model

Collections: `tenants` (`_id, name, key_hash, weight`), `jobs` (single source of truth, DLQ is `status="dead"`),
`fair_state` (one doc per tenant `{_id, weight, vtime}` plus `{_id:"global", V}`), `schedules`.

Job invariants:
- `q = "ready"` only while `pending` or `running`; every other status clears it, so the claim index holds only claimable work.
- `available_at` is `run_at`/retry time while pending and `lease_until` while running, so an expired lease surfaces through the same index as a ready job.
- `propagated = false` is set by every transition into `succeeded | dead | canceled`.

Indexes are created idempotently by `core/db.py:ensure_indexes` (see the function for the full list).

## Lifecycle

| From | To | Trigger |
|---|---|---|
| — | pending / blocked | create |
| blocked / pending | canceled | user cancel, or parent failed with policy `cancel` |
| pending | running | claim (fence+1, attempts+1) |
| running | succeeded / pending (retry) / dead / canceled | fenced finalize |
| running (lease expired) | pending / dead / canceled | claim pass, no fence/attempt bump |
| dead | pending | replay |


## Claim (`services/claim.py`)

One `find_one_and_update` per tenant probe, filter `{tenant_id, q:"ready", $expr: available_at <= $$NOW}`,
sort `priority desc, available_at asc` (served by `claim_ready`, see DSA.md). The update is a two-stage pipeline:

1. **Decide** `_action` from the matched doc: `cancel_requested` → cancel; running with `attempts >= max_attempts` → dead;
   running (so its lease expired) → retry; otherwise → run.
2. **Apply**: only `run` bumps `fence` and `attempts` and sets `lease_until = available_at = $$NOW + lease`.
   `retry` re-queues with `available_at = $$NOW + backoff(attempts)` and records "lease expired";
   `dead` / `cancel` clear `q` and set `propagated:false`.

The worker executes only a doc returned `running` with its own `worker_id`. Settling an expired lease does not count
as an attempt, because the attempt was counted when that run was claimed. A poison job is therefore dead after
exactly `max_attempts` runs. That includes a SIGTERM release, which goes to dead on the final attempt (see Worker).

## Fencing (`services/fencing.py`)

Every worker-owned write (heartbeat, success, failure, cancel-ack, release) filters on
`{_id, fence, status:"running", lease_until > $$NOW}` in the same single-document update, so the check and the write
cannot be separated. `test_every_worker_write_is_fenced` checks each write against each breach. Success and failure also require
`cancel_requested:false`, so a cancel that lands first wins. When a write matches nothing, the worker re-reads the job
to *explain* it: fence changed → lost lease; terminal → drop; not running or lease past DB time → lost lease;
cancel requested → send the (fenced) cancel-ack. All user values go into pipelines through `$literal`.

## Worker (`worker/`)

- `runner.run_job` starts the handler (`wait_for(timeout_seconds)`), the lease keeper and a shutdown-grace timer, and
  waits FIRST_COMPLETED. In `finally` every task is cancelled and awaited, so nothing is orphaned.
- The lease keeper heartbeats every `LEASE/3`. If the DB is unreachable it declares the lease lost once a full lease
  has passed locally (monotonic) since the last renewal was sent, so a partitioned worker stops its handler.
- A finished handler wins over a simultaneous signal: the fenced write decides.
- SIGTERM: stop claiming. The current job gets `SHUTDOWN_GRACE` (below Compose `stop_grace_period`), then it is
  cancelled and handed back with a fenced release. The attempt stays counted, so the release decides inside the update,
  from the document's own counters: `attempts < max_attempts` → pending (available now); otherwise → dead, recording
  "released on worker shutdown".
- DB errors in the loop: capped, jittered exponential backoff. The worker never exits on a DB blip.
- Each pick goes through `fairness.claim_next` (weighted fair tenant order, see Fairness).

## Cancel (`POST /jobs/{id}/cancel`)

- pending/blocked → canceled atomically (200).
- running → `cancel_requested` (202). The worker stops it at its next heartbeat or finalize. If the worker is dead,
  the claim pass cancels the job once the lease expires.
- terminal → 409; other tenant or unknown → 404.

The two steps run in a loop, so a job that changes state between them (claimed, or retried back to pending) is
handled rather than misreported as 409.

## Retries (`services/retry.py`)

- **Delay after the N-th failed run:** `min(cap, base × 2^(N−1)) × U(0.5, 1.0)`, with `BACKOFF_BASE` and
  `BACKOFF_CAP` from env.
- **Where the formula lives:** the worker uses the pure function `backoff()`. The claim pipeline's expired-lease
  branch uses `backoff_ms_expr()`, the same formula as an aggregation expression (`$pow`, `$rand`). One test runs
  both and checks they agree.
- **Failure sources:**
  - a handler exception;
  - `timeout_seconds` exceeded (`asyncio.wait_for`, monotonic);
  - lease expiry, settled by the next claim pass.
- **`PermanentError`:** goes to dead immediately.
- **Attempts exhausted:** the job goes to dead. Attempts are counted at claim time, so a poison job runs exactly
  `max_attempts` times.
- **Error history:** each error is `{at ($$NOW), worker_id, attempt, message}`. Only the last 10 are kept
  (`$slice: -10`), and `error` holds the latest message.

## DLQ (`services/dlq.py`)

- **No separate collection:** the DLQ is just jobs with `status:"dead"`.
- **`GET /dlq`:** lists the tenant's dead jobs with cursor pagination (`tenant_status` index).
- **`POST /dlq/{id}/replay`:** a compare-and-set on `{_id, tenant_id, status:"dead"}`. It sets `pending`, `q:"ready"`,
  `attempts:0`, available now, and clears `cancel_requested`. Of any number of concurrent replays, exactly one
  matches. The rest get 409, or 404 for another tenant's job, and no extra work is created.
- **Fence and error history are kept**, so the next claim takes `fence + 1`. A write from a run that started before
  the job died stays rejected.

## Stats (`GET /stats`)

- **What it returns:** the caller's job counts per status (all six statuses, zero-filled) and a total.
- **How:** one `$match {tenant_id}` + `$group {status}` aggregation over the `tenant_status` index.
- **Consistency:** it runs at `readConcern: "snapshot"`, so every count comes from one point in time and the total
  always equals the sum.
- **Known lag:** an expired lease still counts as `running` until the next claim pass settles it.

## Fairness (`services/fairness.py`)

Start-time fair queueing across tenants. The full algorithm, invariants, the 1:1:3 worked example and the change
made during implementation are in [DECISIONS.md](DECISIONS.md#weighted-fairness-start-time-fair-queueing-sfq).
- One `fair_state` document per pool holds `V` and `{weight, vtime, backlogged}` for every tenant. A charge is one
  atomic pipeline update on it.
- **Pick:** order tenants by start tag (`vtime` if backlogged, else `max(vtime, V)`), then probe each with the atomic
  claim. The first run wins.
- **Charge:** only after a successful claim: `vtime = S + 1/weight`, `V = max(V, min(S, least backlogged vtime))`.
- **Skipping:** a probe that finds nothing eligible (empty, delayed-only or blocked-only) costs no charge and marks
  the tenant idle, so it cannot bank credit.
- **Tenants:** `seed` registers the demo tenants with `register_tenant`. Re-seeding keeps fairness state.

## Workflows (`POST /workflows`, `services/dag.py`)

- **Request:** up to 500 jobs. Each has a `key` and `depends_on` entries, which are either keys in the same workflow
  or ids of existing jobs of the same tenant. Each also has its own `on_parent_failure`: `cancel` (default), `hold`
  or `continue`.
- **Validation (422):** duplicate keys, unknown keys, self-dependency and cycles. Cycles are found with Kahn's
  algorithm, and the error carries the actual path (DSA.md).
- **One transaction (`with_transaction`) creates every job or none:**
  1. **Touch** every external parent (`$inc child_seq`). A parent that is missing or belongs to another tenant
     aborts the transaction with 422.
  2. **Read** the external parents' statuses.
  3. **Insert** all jobs. A child is `pending` only if every parent is already satisfied. Otherwise it is `blocked`,
     or created `canceled` if an external parent already failed and its policy is `cancel`.
- **Why the touch is there.** Without it, a parent could finish after the transaction read it as running but before
  the commit. The sweep that propagates the parent would then find no children (they are not committed yet) and
  mark it done, stranding the child as `blocked` forever.
  - With the touch, the parent is in the transaction's write set.
  - If the parent's completion commits first, the touch hits a **write conflict** and `with_transaction` retries the
    whole callback. The retry reads the parent as finished and records it in `parents_done`.
  - If the touch comes first, the completion **waits** for the commit, so the sweep that propagates the parent can
    see the children.
  - `test_concurrent_parent_completion_never_strands_child` holds this window open and fails without the touch.

`POST /jobs` with `depends_on` (existing job ids) is a one-job workflow through the same function, with its
`Idempotency-Key` stored on that job. A concurrent duplicate makes its transaction's insert fail with a duplicate
key, so nothing is created and the existing job is returned (200).

## Dependency resolution and propagation

- **Every terminal transition sets `propagated:false`:** worker success, failure → dead, cancel-ack, release → dead,
  the claim pipeline's dead/cancel, the cancel API, and cascade cancels.
- **The repair sweep is the only reconciliation path.** It runs in every worker's maintenance loop (about every 1s,
  jittered). It takes terminal jobs with `propagated:false`, oldest first, in bounded batches, and propagates each.
  Children therefore react within about one interval.
- **Resolve edge.** One pipeline update on `{_id: child, status: "blocked", depends_on: parent}`:
  - `parents_done = $setUnion(parents_done, [parent])`;
  - if `$setIsSubset(depends_on, parents_done)`, the child becomes `pending` with `q:"ready"` and
    `available_at = run_at`, so its own `run_at` still applies.
  - Record and check are one atomic step. Of two parents finishing together, only one update can see the full set
    while the child is still `blocked`, so the child is unblocked exactly once. Repeating an edge is a no-op.
- **Propagation is a BFS from a terminal job.** Its direct blocked children are found through the `depends_on`
  index. For each child:

  | parent outcome | child policy | action |
  |---|---|---|
  | succeeded | any | resolve edge |
  | dead / canceled | `cancel` | blocked → `canceled`, `canceled_by = parent`, `propagated:false`; enqueue if newly canceled |
  | dead / canceled | `hold` | nothing: stays blocked until the parent is replayed and succeeds |
  | dead / canceled | `continue` | resolve edge (the failed dependency counts as satisfied) |
  | dead / canceled | `cancel`, child already **running** (defensive; should not occur) | set `cancel_requested` + `canceled_by` only. Status, fence and lease are untouched; the child's worker acks via heartbeat → fenced cancel-ack |

  - `visited` only stops a job from being traversed twice. Every incoming edge is still handled by its own parent,
    so a `continue` child with two failed parents receives both edges.
  - The job is then marked `propagated:true`, but only if it is still in the status that was propagated.
- **Crash recovery.** A crash after the terminal write, or partway through propagation, leaves `propagated:false`.
  The next sweep redoes it, and every step is idempotent. Concurrent sweeps on all workers are safe for the same
  reason.
- **Replay** sets `propagated:true` along with `pending`. The dead outcome is superseded, so `hold` children wait for
  the job's next terminal outcome instead.

## Cron (`/schedules`, `services/schedules.py`)

- **Schedule:** a five-field cron expression evaluated in UTC (validated with croniter; 422 otherwise) and a job
  template. Schedules are tenant-scoped: list, create and delete only touch the caller's own.
- **`fire_due`** runs in every worker's maintenance loop. For each schedule with `next_run_at <= db_now()`:
  1. **Insert first.** The job is created with `schedule_id` and `tick = next_run_at`. The unique `(schedule_id,
     tick)` index lets exactly one insert per tick succeed across all workers; the others get `DuplicateKeyError`
     and move on.
  2. **Then CAS.** `update_one({_id, next_run_at: tick}, {next_run_at: next cron time after now})`. Only one worker
     advances it.
- **Crash between 1 and 2.** The next pass hits the duplicate key (no second job) and then advances.
- **Missed ticks (downtime).** The next time is computed from *now*, not from the tick, so any number of missed
  ticks produce one catch-up job.

## Failure halfway through an operation

Every multi-step operation is either a single-document atomic update, one transaction, or a sequence whose
intermediate states are valid and repaired by an idempotent retry.

| Operation | Crash point | What remains | How it recovers |
|---|---|---|---|
| Create job | — | single insert | atomic; an `Idempotency-Key` retry returns the same job |
| Create workflow / dependent job | anywhere | nothing (transaction aborts) | client retries; a write conflict with a parent completion is retried by `with_transaction` |
| Claim | — | single `findAndModify` | atomic |
| Claim → fairness charge | after claim, before charge | one run not charged | accepted, bounded under-charge (DECISIONS: SFQ limitations) |
| Running a job | worker SIGKILL / host loss | `running` with a lease | lease expires; the next claim pass retries with backoff, or marks dead on the last attempt; a new fence rejects the old worker |
| Running a job | worker frozen or partitioned | same, plus a zombie | the zombie's writes fail the fence/lease filter; it stops its own handler after one lease without a heartbeat |
| Worker SIGTERM | during a job | — | finish within `SHUTDOWN_GRACE`, else fenced release (pending, or dead on the final attempt) |
| Terminal write → propagation | between them, or mid-BFS | `propagated:false` | the repair sweep redoes it; every step (resolve edge, cascade cancel, mark propagated) is idempotent |
| Cron tick | after insert, before CAS | the tick's job exists, schedule not advanced | the next pass hits the unique `(schedule_id, tick)` index (no duplicate), then advances |
| Cancel API | between its two conditional steps | — | loops until one step matches or the job is terminal |
| Replay | — | single CAS | atomic; concurrent replays: exactly one wins |
| Mongo outage | any time | — | the API returns errors / `/health` 503; workers back off (capped, jittered) and resume; in-flight jobs whose leases lapse are retried |

## Threat note (draft)

> This draft could not be checked against BRIEF §10: the brief was not available. It covers the failure modes named
> in the task (worker crashes, zombie workers, races, tenant floods, failing dependencies) plus basic security.
> Status: **defended**, **partial** or **not defended**.

| Threat / failure | Status | How, or why not |
|---|---|---|
| Worker crash mid-job | Defended | Lease expiry plus a claim-pass retry with backoff; attempts are counted at claim, so poison jobs still end in the DLQ (`test_crash`, `test_lease`) |
| Slow / frozen ("zombie") worker | Defended | Fencing token, plus `status:"running"` and `lease_until > $$NOW` in every worker write (`test_fencing` matrix); the zombie stops itself after one lease without a heartbeat |
| Duplicate execution | Partial | At most one run can *commit a result* (fence). A handler may still *execute* twice (at-least-once), so external side effects must be idempotent |
| Races between claimers | Defended | Single-document atomic claim (`test_claim`: 50 claimers, 0 duplicates) |
| Races: cancel vs completion, replay vs replay, parent completion vs child creation, concurrent parents, concurrent cron ticks | Defended | CAS filters, the `child_seq` write conflict, the `$setUnion`/`$setIsSubset` resolve edge, and a unique tick index (tests in the requirement map) |
| Worker clock skew | Defended | All lease, run and cron times come from the DB clock (`$$NOW`, `hello.localTime`); workers use only `monotonic` (`test_clock_skew`) |
| Tenant flood (one tenant submits a huge backlog) | Partial | SFQ keeps other tenants' weighted share of *claims* (`test_fairness`). There is **no per-tenant submission rate limit or quota**, so a flood still consumes storage and API capacity |
| Expensive jobs from one tenant | Not defended | Fairness counts jobs, not runtime; `timeout_seconds` (≤ 3600) bounds a single run |
| Failing dependencies | Defended | Per-child `cancel` / `hold` / `continue`; cascades are idempotent and crash-repaired by the sweep (`test_cascade`) |
| Poison job | Defended | `max_attempts` ≤ 10 with exponential backoff, then the DLQ; `PermanentError` skips retries |
| Cross-tenant access | Defended | Every query is scoped by the tenant id derived from the API key; another tenant's ids return 404/422 (`test_isolation` and others) |
| API key theft / brute force | Partial | Keys are stored as SHA-256 hashes, never in code or images. There is no rate limiting, key rotation, expiry or TLS in this deployment |
| Operator / NoSQL injection via payloads | Defended | All user values in update pipelines are wrapped in `$literal`; tenant ids in fairness state go through `$getField`/`$setField`, never field paths |
| Oversized requests | Partial | Payload ≤ 64 KB, workflow ≤ 500 jobs, bounded field sizes. No global request-size or connection limits beyond the server defaults |
| Malicious handler code | Not defended | Handlers are trusted code inside the worker process; there is no sandboxing |
| MongoDB unavailable / data loss | Partial | Clients back off and recover. A single-node replica set has no redundancy; production needs a 3-member set (see below) |

## Deployment and scaling

**Current (this repo):**
- One Docker Compose host: one API container and three worker containers.
- A single-node MongoDB replica set, there only so transactions work.
- Fairness state in one document; maintenance (cron and sweep) in every worker.

**Proposed for production on AWS. Not implemented.**
- **Database.** MongoDB Atlas on AWS, or a self-managed 3-member replica set across three AZs, with majority writes.
  Amazon DocumentDB would need verification before use: its MongoDB compatibility differs, and this code relies on
  pipeline updates and operators such as `$getField`, `$setField`, `$dateAdd` and `$rand`.
- **Compute.** The API and workers on ECS Fargate (or EKS) as separate services.
  - The API sits behind an ALB with TLS and AWS WAF rate limiting per key.
  - Workers autoscale on the ready backlog: a custom CloudWatch metric from a `q:"ready"` count.
- **Secrets.** API keys and the DB URI in AWS Secrets Manager. Keys are issued per tenant, with rotation.
- **Shutdown.** Rolling deploys rely on SIGTERM → grace → fenced release. ECS `stopTimeout` must exceed
  `SHUTDOWN_GRACE`.
- **Scaling limits of the current design, and the next steps:**
  - **Fairness document hot spot.** Every claim writes it. Shard tenants into several pools (one doc each), or move
    to per-tenant docs with V maintained by a periodic aggregate.
  - **O(T) probes per pick.** Keep a per-tenant ready-count hint (or a `ready_tenants` set) so empty tenants are
    skipped without a probe.
  - **Every worker runs cron and the sweep.** Fine for 3 workers. With many workers, run them on a few dedicated
    maintenance replicas, or elect one with a lease document. Correctness doesn't depend on it; it only cuts
    wasted queries.
  - **`jobs` growth.** A TTL index or archival for terminal jobs older than N days. The claim index stays small
    either way, because it is partial on `q:"ready"`.
  - **Sharding `jobs` by `tenant_id`.** Every hot query (claim, list, stats) includes `tenant_id`. Transactions then
    become cross-shard only for workflows with external parents.
