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
