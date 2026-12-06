# Decisions: AI suggestions corrected

Every AI suggestion is reviewed before commit; corrections are recorded as they happen.

| # | AI proposal | Problem | Fix | Verified by |
|---|---|---|---|---|
| 1 | SFQ read → pick → claim → update vtime as loose steps | Charge not atomic, stale state | Charge only after a successful claim, one atomic pipeline update. Crash gap documented | test_fairness concurrent |
| 2 | Claim pipeline bumped attempts/fence on the dead/cancel path | Inflated attempts, needless fence bumps | Two-stage pipeline: decide action, then mutate | test_dlq, test_lease |
| 3 | Expired lease reclaimed and re-run immediately | Violates lease-expiry backoff | `retry` branch in the claim pipeline | test_lease |
| 4 | Parent completion as `$addToSet` followed by a separate check | Crash gap leaves the child blocked | One pipeline with `$setUnion` + `$setIsSubset` | test_dag |
| 5 | Cascade canceled all descendants | Ignored per-job `on_parent_failure` and running descendants | Per-node policy table | test_cascade |
| 6 | Visited set also skipped a node's second parent edge | `continue` child with two failed parents blocked forever | Visited controls traversal only; each edge resolved idempotently | test_cascade diamond |
| 7 | Workflow referencing an existing parent, no coordination | Missed wakeup if parent completes during creation | Superseded: the repair sweep is the single reconciliation mechanism, no creation transaction on the completion path | test_dag |
| 8 | Fenced writes didn't check lease validity | Expired-but-unclaimed worker could still finish | `lease_until > $$NOW` in every fenced filter | test_lease |
| 9 | Claim index assumed efficient | No evidence | explain() for both variants + partial index + automated test | DSA.md, test_claim |
| 10 | Plan assumed work could be committed from the TaskQueue folder | Folder sat inside an unrelated parent git repo | `git init` inside TaskQueue before the first commit | `git rev-parse --show-toplevel` |
| 11 | Foundation made `/health` authed to give the 401 tests a target | Health probes (Docker, load balancers) can't carry tenant keys; the plan specified a plain DB ping | `/health` is public and pings the DB (503 when down); 401 tests target `/jobs` | test_health, test_auth |
| 12 | `db_now()` returned `hello.localTime` as-is, assuming `tz_aware=True` applied | `db.command` decodes with default codec options, so the value was naive and would break comparisons with aware datetimes | Normalise to UTC-aware in `clock.py`, covered by `test_db_now_is_utc_aware` | test_health |
| 13 | Put user-supplied values (result, error message, worker id) straight into update pipelines | In a pipeline, a string starting with `$` or an object with `$` keys is evaluated as an expression, so a handler result like `{"$add": [1, 2]}` would be executed or rejected | Wrap every user value in `$literal` | test_fencing (result round-trips) |
| 14 | Classify a rejected write by checking `cancel_requested` first | A zombie whose job was taken over (or terminal) but still flagged cancel would send a cancel-ack; harmless (fenced) but misreports | Order: fence changed → lost; terminal → drop; not running or lease past DB now → lost; then cancel | test_fencing |
| 15 | Run the claim index check with the original random data | Due jobs sort first within each priority anyway, so `totalKeysExamined == 1` proved nothing about the `available_at` bound | Adversarial data (all top-priority keys delayed) and print `indexBounds`; both variants bounded | DSA.md, test_claim_query_uses_index |
| 16 | Cancel as "step 1 pending→canceled, step 2 running→cancel_requested, else 409" | A job retried from running back to pending between the two steps matches neither and gets a false 409 | Repeat both steps until one matches or the job is terminal/missing | test_cancel |
| 17 | Treat a DB error during heartbeat as "keep running until the next heartbeat succeeds" | A partitioned worker would keep executing indefinitely while another worker re-runs the job | Monotonic guard: lease declared lost once a full lease passes since the last renewal was sent; each heartbeat is bounded by `asyncio.timeout(LEASE/3)` | test_fencing::test_partitioned_worker_stops_its_handler |
| 18 | Index evidence from an explained `find` | The worker sends `findAndModify` with a pipeline update, not `find`, so the evidence was for a stand-in | Explain the exact `findAndModify` (explain does not write) in the script and the test | DSA.md, test_claim_query_uses_index |
| 19 | Fenced SIGTERM release always went back to `pending`, documented as a limitation | A job released on its final attempt ran again as attempt `max_attempts + 1`, breaking "every claim is an attempt" (raised in review) | Release decides in the update: attempts left → pending, exhausted → dead with "released on worker shutdown"; attempts never decremented | test_shutdown (real worker subprocess + SIGTERM), Docker gate |
| 20 | No API healthcheck in Compose | `up --wait` returned before uvicorn listened, so the first request failed (seen in the Phase 3 gate) | Stdlib `urllib` healthcheck on `/health` (slim image has no curl) | `docker compose up --build --wait`, API `healthy` |
| 21 | Fenced writes asserted by a few spot tests | No single proof that *every* worker write checks fence, running status and lease (raised in review) | Matrix test: 5 writes × {valid, stale fence, expired lease, not running}; a rejected write must leave the doc byte-identical | test_fencing::test_every_worker_write_is_fenced |

## Plan adjustments

- `retry.backoff` moved from Phase 4 into Phase 3: the claim pipeline's expired-lease `retry` branch needs it.
- Fenced writes live in `services/fencing.py` (not listed in the plan's module tree) so `claim.py` only claims.
- Running-job cancel returns 202 (accepted, worker will stop it); pending/blocked cancel returns 200.
- Per the approved direction, the repair sweep is the only reconciliation path for children; workers do not propagate inline after a terminal write.

## Deferred extras

(none yet)
