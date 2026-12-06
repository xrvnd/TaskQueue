# Data structures & algorithms

## Claim query: index evidence

**Query.** `find_one_and_update({tenant_id, q:"ready", available_at <= now}, sort={priority:-1, available_at:1})`
**Index.** `claim_ready`: `{tenant_id:1, priority:-1, available_at:1}`, partial on `q:"ready"`.
Only `pending`/`running` jobs carry `q:"ready"`, so finished jobs (most of the collection over time) are not in the index at all.

**Method.** `scripts/explain_claim.py` seeds 100,000 jobs across 3 tenants into a scratch DB:
40% succeeded, 5% dead, 15% delayed 1h, 10% running with a live lease, 30% due.
It is adversarial on purpose: **every priority-9 job of the probed tenant is delayed**, so a plan that could not bound
`available_at` would have to walk all of them before finding due work.
Both filter variants were explained with `executionStats`:
`docker compose --profile test run --build --rm tests python scripts/explain_claim.py`.

| Variant | Plan | `available_at` bound | keys examined | docs examined |
|---|---|---|---|---|
| `$expr: {$lte: ["$available_at", "$$NOW"]}` | LIMIT ← FETCH ← IXSCAN `claim_ready` | `[MinKey, now]` + residual `$expr` on FETCH | 2 | 1 |
| `available_at: {$lte: hello.localTime}` literal | LIMIT ← FETCH ← IXSCAN `claim_ready` | `[minDate, now]` | 2 | 1 |
| **Actual command**: `findAndModify` with the claim pipeline, `$expr` filter | UPDATE ← LIMIT ← FETCH ← IXSCAN `claim_ready` | `[MinKey, now]` + residual `$expr` | 2 | 1 |

**Decision: `$expr` + `$$NOW`.** MongoDB folds `$$NOW` into a constant, derives the same index bound, and evaluates the
residual `$expr` only on the single fetched document. This keeps one clock (the server's, at execution time) and saves a
`hello` round-trip per probe. No SORT stage: the index order already is the claim order. The extra key examined is the
index seek past the delayed priority-9 range, which costs index work only.
The first two rows compare filter variants with `find`. The third explains the exact `findAndModify` the worker
sends (explain does not apply the update), so the evidence covers the real query.
`tests/test_claim.py::test_claim_query_uses_index` explains that same `findAndModify` and asserts the plan (IXSCAN on `claim_ready`, no COLLSCAN or SORT,
1 doc examined) on every test run.

<details><summary>Raw explain summaries</summary>

```json
{
  "expr_NOW": {
    "stages": "LIMIT <- FETCH <- IXSCAN",
    "indexName": "claim_ready",
    "indexBounds": {
      "tenant_id": [
        "[\"acme\", \"acme\"]"
      ],
      "priority": [
        "[MaxKey, MinKey]"
      ],
      "available_at": [
        "[MinKey, new Date(1796531616390)]"
      ]
    },
    "residualFilters": [
      {
        "$expr": {
          "$lte": [
            "$available_at",
            {
              "$const": "2026-12-06 04:33:36.390000"
            }
          ]
        }
      }
    ],
    "nReturned": 1,
    "totalKeysExamined": 2,
    "totalDocsExamined": 1,
    "executionTimeMillis": 0
  },
  "literal_hello_localTime": {
    "stages": "LIMIT <- FETCH <- IXSCAN",
    "indexName": "claim_ready",
    "indexBounds": {
      "tenant_id": [
        "[\"acme\", \"acme\"]"
      ],
      "priority": [
        "[MaxKey, MinKey]"
      ],
      "available_at": [
        "[new Date(-9223372036854775808), new Date(1796531616389)]"
      ]
    },
    "residualFilters": [],
    "nReturned": 1,
    "totalKeysExamined": 2,
    "totalDocsExamined": 1,
    "executionTimeMillis": 0
  },
  "findAndModify_expr_NOW": {
    "stages": "UPDATE <- LIMIT <- FETCH <- IXSCAN",
    "indexName": "claim_ready",
    "indexBounds": {"tenant_id": ["[\"acme\", \"acme\"]"], "priority": ["[MaxKey, MinKey]"],
                    "available_at": ["[MinKey, new Date(1796532385065)]"]},
    "residualFilters": [{"$expr": {"$lte": ["$available_at", {"$const": "2026-12-06 04:46:25.065000"}]}}],
    "nReturned": 1,
    "totalKeysExamined": 2,
    "totalDocsExamined": 1,
    "executionTimeMillis": 0
  }
}
```
</details>

## Workflow validation: Kahn's algorithm

`services/dag.py:find_cycle`. V = jobs in the workflow (≤ 500), E = local dependency edges.

1. Build the parent lists, the child lists and each node's in-degree (local parents only): O(V + E).
2. Kahn: start a FIFO queue with every in-degree-0 node. Pop a node, decrement each child's in-degree, and push a
   child when it reaches 0. Each node and edge is touched once: **O(V + E)**.
3. If fewer than V nodes were freed, the unfreed ones contain a cycle. A three-colour DFS over just those nodes
   finds a back edge, and the path from that ancestor gives the cycle. Also O(V + E).
   - The 422 message reads `a -> b -> c -> a`, where `x -> y` means x depends on y.
   - A self-dependency is a 1-cycle: `a -> a`.

External parents (existing job ids) cannot be part of a cycle, because they already exist and cannot depend on
new jobs. They are checked inside the transaction instead: they must exist and belong to the same tenant.

## Dependency resolution

| Operation | Index / structure | Cost |
|---|---|---|
| Children of a job (propagation) | `children`: multikey `{depends_on: 1}` | O(log n + children), no collection scan |
| Resolve one edge | single-doc pipeline: `$setUnion` + `$setIsSubset` on `depends_on` / `parents_done` | O(d log d), d = number of the child's parents (≤ 500) |
| Find work for the repair sweep | `repair_sweep`: partial `{propagated, updated_at}` where `propagated:false` | O(log n + k). The index holds only unpropagated jobs |
| Cascade from one terminal job | BFS with a FIFO queue and a `visited` set | O(V + E) over the affected subgraph |
| Cron tick dedup | `cron_tick`: unique partial `{schedule_id, tick}` | O(log n) per insert |
| Due schedules | `{enabled, next_run_at}` | O(log n + due) |

`parents_done` stores the satisfied parent ids themselves, not a count. Re-applying an edge is a set union and
therefore a no-op, and the subset test is exact even when the same parent is resolved twice.

## Weighted fair scheduling (SFQ)

The full algorithm, invariants, a 1:1:3 worked example and the concurrency correction are in
[DECISIONS.md](DECISIONS.md#weighted-fairness-start-time-fair-queueing-sfq). The data structure is one pool
document, `{V, tenants: {id: {weight, vtime, backlogged}}}`.

| Step | Cost |
|---|---|
| Read the pool doc and sort tenants by start tag `(vtime if backlogged else max(vtime, V), id)` | O(T log T) |
| Probe tenants in order with the claim (partial-index seek each) | up to T × O(log n) |
| Charge: one pipeline update, including `min` over backlogged vtimes for the V cap | O(T) on one document |

Fairness counts jobs: each claim is one unit of work, whatever the job's runtime. This matches the brief ("count each
job as one unit of work"); weighting by execution cost is not implemented.

Over any window where a set of tenants stays backlogged, tenant t receives `weight_t / Σ weights` of the claims, ±
about one increment plus the concurrency skew (≤ W per round). Measured with 3 real workers: 20.0 / 20.0 / 60.0% over
240 claims.

## Retry backoff

`delay(N) = min(cap, base · 2^(N−1)) · U(0.5, 1.0)` after the N-th failed run: O(1). With base 2s and cap 300s:

| failed run N | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | ≥ 9 |
|---|---|---|---|---|---|---|---|---|---|
| full delay (s) | 2 | 4 | 8 | 16 | 32 | 64 | 128 | 256 | 300 |
| jittered range (s) | 1–2 | 2–4 | 4–8 | 8–16 | 16–32 | 32–64 | 64–128 | 128–256 | 150–300 |

The jitter spreads retries of jobs that failed together, so they don't hit a recovering dependency in lockstep.
The same formula is evaluated inside the claim pipeline for expired leases (`$pow`, `$rand`), and a test checks
both.
