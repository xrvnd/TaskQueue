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
| 22 | SFQ with per-tenant docs plus a separate `{_id:"global", V}` doc | A charge (tenant vtime) and the V advance were two writes on two documents, so they were not atomic | One pool document holds V and every tenant's vtime; the charge is one pipeline update | test_fairness |
| 23 | SFQ snapped every charge to V (`S = max(vtime, V)`) | Under concurrent workers V runs ahead of tenants that are still backlogged, and the snap throws away their owed service on every charge. With weights 1:1:3 and 3 claimers, C got 29 of 300 claims instead of 180; 1 claimer gave the exact 180/60/60. **AI miss:** the "checked before implementing" simulation was serial only and never modelled concurrent charges | Snap only tenants that were idle: a `backlogged` flag set by a charge and cleared when a probe finds nothing eligible (SFQ's actual rule). Accepted limitation: a stale empty probe can clear `backlogged` concurrently with a new arrival; the tenant is then snapped to V and may temporarily lose some service, but it can never accumulate idle credit or gain a burst | test_fairness::test_weighted_shares_under_concurrent_claimers (fails on v1); test_late_tenant_is_not_starved |
| 24 | V advanced as `max(V, S)` (largest start tag charged) | Under concurrency V overshot backlogged tenants, so a newcomer joining at V waited behind them: its first claim came at position 10 instead of about 1 | `V := max(V, min(S, least backlogged vtime))`; keeps the invariant V ≤ every backlogged vtime, and serial behaviour is unchanged | test_fairness::test_late_tenant_is_not_starved |
| 25 | Race test for workflow creation vs parent completion ran the sweep only after both finished | The missed-wakeup window (parent finishes and is swept between the transaction's read and its commit) was never hit. Mutation check: the test still passed with the `child_seq` touch removed | Sweeps run continuously during creation, and the test holds the transaction open 20ms after the touch (`_touch_parents` seam). Without the touch it fails; with it, it passes | test_dag::test_concurrent_parent_completion_never_strands_child (mutation-checked) |
| 26 | Plan: propagate inline after each terminal write, with the sweep as a backup after 5s | Two code paths for one guarantee, and the approved direction was a single mechanism | The sweep is the only propagation path, with no age filter, so children react within about one maintenance interval (~1s) | test_dag, test_cascade |
| 27 | Replay left `propagated:false` from the dead state | A replayed (now pending) job would sit in the sweep's partial index, and if the sweep had not run yet, `cancel` children would be cancelled for an outcome that no longer stands | Replay sets `propagated:true`; the job's next terminal transition sets it false again | test_cascade::test_hold_waits_for_replay_and_success |
| 28 | Duplicate idempotency key in the dependent-job path caught as `DuplicateKeyError` | Inside the workflow transaction the insert used `insert_many`, which reports duplicates as `BulkWriteError`; concurrent keyed requests returned 500 | A single-job workflow inserts with `insert_one` | test_job_dependencies::test_idempotency_with_dependencies |
| 29 | Tenant order tie-broken by id only (after the #24 cap) | An arriving tenant's tag floats at V, and V equals the least-served backlogged tenant's vtime, so the newcomer *ties* with it and loses on id indefinitely. `test_late_tenant_is_not_starved` failed 5 of 8 runs (first claim at 7–10). It had passed its first 5 runs, and a later full-suite run caught it | Ties go to non-backlogged (arriving) tenants first. Both are at the same virtual time, so neither order is unfair, and the newcomer waits only for claims already in flight. The test's bound on the 5th claim now allows the documented skew of W per round | test_fairness 10× consecutive green; full suite |
| 30 | Gate command piped pytest through `tail` | The pipeline's exit status was `tail`'s, so commit `46f9922` (docs + `worker_id`) went in while the late-tenant test was failing | Fixed in the next commit; gate commands now check pytest's own status (`set -o pipefail`) | git history |

## Weighted fairness: start-time fair queueing (SFQ)

> **Changed during implementation (needs sign-off).** The version agreed before implementation (commit 2a14afd)
> had two rules: snap *every* charge to V (`S = max(vtime, V)`), and advance `V = max(V, S)`. Both are correct for
> one serial scheduler. With concurrent workers they failed the required property: weights 1:1:3 got
> **137 / 134 / 29** claims out of 300 instead of 60/60/180, while one claimer gave exactly 180/60/60. The
> implemented algorithm below changes those two rules (#23, #24). The serial behaviour and the 1:1:3 worked example
> are unchanged.

**State: one document per scheduling pool** (`fair_state`, `_id: "default"`):
`{_id, V, tenants: {<tenant_id>: {weight, vtime, backlogged}}}`. V and every tenant's state are in the same
document, so a charge reads and writes them in one atomic update (#22).

**Definitions**
- `vtime_t` is the *finish tag* of tenant t's last charged claim: the weighted service t has received.
- `backlogged_t` is true from t's first charged claim until a probe finds nothing eligible for t.
- **Start tag** of t's next claim: `S_t = vtime_t` if backlogged, else `max(vtime_t, V)`. Only a tenant that was
  idle restarts at V. This is SFQ's rule: a flow that *becomes* backlogged starts at `max(F_prev, V)`.
- **V (global virtual time)** is the system's current virtual time: it never exceeds the finish tag of any
  backlogged tenant. It only moves inside a charge and is monotone.

**Selection.** Read the pool doc once. Order tenants by `(S_t, backlogged_t, tenant_id)` ascending. On equal start
tags an arriving tenant goes first (#29), and the id makes the order deterministic. Probe in that order with the atomic claim (`claim_one`). The first probe that starts a run wins.
- A probe that finds nothing eligible skips the tenant: no charge, and if it was backlogged, `mark_idle` clears the
  flag. "Eligible" is exactly the claim filter (`q:"ready"` and `available_at <= $$NOW`), so delayed jobs (future
  `available_at`) and blocked jobs (no `q`) never make a tenant look backlogged.
- Probes that only settle an expired lease (retry/dead/cancel) are not runs: no charge, and the probe moves to the
  same tenant's next job.
- If every tenant is empty the worker idles with jitter. If only one tenant has work, it gets every claim: no
  capacity is wasted.

**Charge (only after a successful claim).** One pipeline update on the pool doc:
1. `S := vtime_t if backlogged_t else max(vtime_t, V)`
2. `vtime_t := S + 1/weight_t`; `backlogged_t := true`
3. `V := max(V, min(S, least vtime among backlogged tenants))`

It reads `vtime`, `backlogged` and `V` from the document at write time, not from the selection snapshot, so
concurrent charges never lose an update. Tenant ids are addressed with `$getField`/`$setField`, never interpolated
into field paths.

**Invariants**
1. **V ≤ vtime of every backlogged tenant, at all times.** This is the invariant v1 broke.
   - A charge keeps it, because of the cap in step 3.
   - `mark_idle` only removes a tenant from the backlogged set.
   - A new tenant joins idle.
2. **No banked credit.** An idle tenant's next start tag is snapped up to V. By invariant 1 it rejoins no further
   ahead than the least-served backlogged tenant.
3. **A backlogged tenant never loses service it is owed.** It is never snapped, so its start tag is its own finish
   tag, and every claim advances it by exactly `1/weight`.
4. **Weighted share.** For continuously backlogged tenants, claims are proportional to weight: picking the minimum
   start tag keeps their finish tags within one increment of each other (plus the bounded skew below).
5. Every started run is charged exactly once, except a worker crash between claim and charge (limitation below).
6. Priority and age only order jobs *inside* the chosen tenant (the claim index sort). A tenant cannot use priority
   to jump ahead of other tenants.

**Worked example, weights A=1, B=1, C=3** (increments 1, 1, 1/3; everyone starts idle, V=0):

| claim | start tags A / B / C | pick | after charge |
|---|---|---|---|
| 1 | 0 / 0 / 0 | A (id tie-break) | A.vtime=1, V=0 |
| 2 | 1 / 0 / 0 | B | B.vtime=1, V=0 |
| 3 | 1 / 1 / 0 | C | C.vtime=1/3, V=0 |
| 4 | 1 / 1 / 1/3 | C | C.vtime=2/3, V=1/3 |
| 5 | 1 / 1 / 2/3 | C | C.vtime=1, V=2/3 |
| 6 | 1 / 1 / 1 | A | A.vtime=2, V=1 |

Every 5 claims: A 1, B 1, C 3, which is 20/20/60. The implementation reproduces this trace exactly when claims are
serial: checked against the real `charge` / `tenant_order` on MongoDB.

**Concurrency**
- Workers select from a possibly stale snapshot, so up to W workers can pick the same tenant in one round. Each of
  those claims is still charged atomically against the live document.
- Invariant 1 means a stale pick can make the picked tenant run ahead. It can no longer push V past the others,
  so the skew is bounded by about W per round and does not accumulate.
- Evidence: `test_weighted_shares_under_concurrent_claimers` (6 concurrent claimers, 1,000 claims, ±5 pts) failed
  on v1 and passes on the implemented version 5 runs in a row.
- Evidence on the real stack, with 3 worker processes. acme, globex and initech (weights 1/1/3) each got 150 echo
  jobs, all with the same `run_at` so no tenant had a head start. Shares by completion order:

  | first N succeeded | acme | globex | initech |
  |---|---|---|---|
  | 100 | 21.0% | 20.0% | 59.0% |
  | 200 | 19.5% | 20.0% | 60.5% |
  | 240 | 20.0% | 20.0% | 60.0% |

  initech ran out of jobs at claim 249, as predicted (150 / 0.6 = 250). After that only acme and globex were
  backlogged, and they split the rest evenly.

**Known limitations**
- **Crash gap between claim and charge.** Claim and charge are separate writes; there is no reservation protocol,
  by agreement. A worker that crashes after claiming but before charging leaves that one run uncharged: a bounded
  under-charge of one claim per crash.
- **Stale empty probe (accepted, see #23).** A probe that found a tenant empty can clear `backlogged` at the same
  moment a new job arrives for it. That tenant's next claim is then snapped up to V, so it may temporarily lose
  some service it was owed. It can never gain from this: a snap only moves the start tag *up*, so the tenant can't
  accumulate idle credit or get a burst. `test_late_tenant_is_not_starved` stays as the regression test.
- **`mark_idle` is a separate write.** If a crash loses it, a tenant stays flagged backlogged while idle. When it
  returns it continues from its old vtime, and invariant 1 still caps V. So at worst it gets a small burst bounded
  by how far behind V it was.
- **Fairness counts jobs, not job cost.**
- **Cost per pick:**
  - one pool read and an O(T log T) sort;
  - up to T index probes of O(log n) each;
  - a charge whose cap scans the T tenant entries.
  Idle tenants sort at or below V, so each pick probes them first: O(idle T) empty probes per claim, plus one
  conditional write when a tenant drains. All charges serialize on one small document. That is fine at demo scale.
  To scale out, shard pools, or keep a per-tenant ready-count hint so empty tenants are skipped without a probe.

## Plan adjustments

- `retry.backoff` moved from Phase 4 into Phase 3: the claim pipeline's expired-lease `retry` branch needs it.
- Fenced writes live in `services/fencing.py` (not listed in the plan's module tree) so `claim.py` only claims.
- Running-job cancel returns 202 (accepted, worker will stop it); pending/blocked cancel returns 200.
- Per the approved direction, the repair sweep is the only reconciliation path for children; workers do not propagate inline after a terminal write.
- `/stats` returns per-status counts and a total, as in the plan. (At Phase 4 the assessment brief was not available
  to check for further required fields; it is not part of this repository.)
- Running descendants under `cancel`: defensive path. A child normally runs only after every parent is satisfied, so
  this should not occur. If propagation does find one, it sets `cancel_requested` (and `canceled_by`) and leaves
  status, fence and lease alone. The child's worker acknowledges at its next heartbeat with the fenced cancel-ack,
  or the claim pass cancels it after its lease expires.
- `POST /jobs` accepts `depends_on` / `on_parent_failure` and reuses the one-job workflow path (`jobs._create_dependent`
  → `dag.create_workflow`), so there is one dependency implementation. Schedule templates reject `depends_on`.
- Cron concurrency is tested with three schedulers that each have their own MongoDB client, inside one test
  process. That is the same DB-level race as three worker processes. The real three-worker stack was exercised in
  the Docker gate.
- **Phase 5 single commit (`ad15790`).** The plan was one commit per green step (workflows, resolution, propagation,
  cron). All four steps were built before the first commit, and their docs live in the same ARCHITECTURE/DSA/
  DECISIONS sections, so splitting afterwards would have meant reconstructing intermediate states. The steps were
  verified together (90 tests) and committed as one. Later steps went back to one commit each (`9529091`, `244cb55`).
- **Cron concurrency test.** `test_cron.py::test_concurrent_schedulers_create_one_job_per_tick` runs three schedulers
  as **three separate MongoDB clients inside one test process**, not three separate scheduler processes. The race
  is decided by the unique index and the CAS in MongoDB, so it is the same either way. The real three-worker stack
  was exercised in the Docker gate (one tick, one job).
- **`JobOut` exposes `worker_id`**, so the README demos can name the worker to kill or pause without a DB shell.

## Deferred extras

(none yet)
