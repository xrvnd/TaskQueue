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
| workers | Added in Phase 3 |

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

Claim, fencing, fairness, DAG and cron sections are added with the phases that implement them.
