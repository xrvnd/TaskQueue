# TaskQueue

Multi-tenant distributed job scheduler: Python 3.12, FastAPI, MongoDB 7 (single-node replica set), Docker Compose.
It stays correct under worker crashes, slow "zombie" workers, races, tenant floods and failing dependencies.

- [ARCHITECTURE.md](ARCHITECTURE.md): design, lifecycle, failure handling, lost replies, scaling, what's next.
- [Threat note](#threat-note) and [compliance status](#compliance-status) are at the end of this README.
- [DSA.md](DSA.md): index evidence, algorithms and complexity.
- [DECISIONS.md](DECISIONS.md): AI suggestions that were corrected, the fairness algorithm, plan deviations.

## Fresh-clone setup

Prerequisites: Docker with Compose v2, `curl`, `python3` (only for pretty-printing and the fairness demo script).

```bash
git clone <repo-url> TaskQueue && cd TaskQueue
cp .env.example .env
docker compose up --build --wait      # mongo (replica set) → seed (once) → api :8000 + worker-1..3
curl -s localhost:8000/health         # {"status":"ok"}
```

- `--wait` returns once Mongo and the API are healthy. The API healthcheck calls `/health`, which pings Mongo.
- `seed` creates three demo tenants with API keys from `.env`:

  | tenant | key | weight |
  |---|---|---|
  | `acme` | `demo-key-acme` | 1 |
  | `globex` | `demo-key-globex` | 1 |
  | `initech` | `demo-key-initech` | 3 |

- Every request except `/health` needs `X-API-Key`.
- **Topology:** `docker-compose.yml` defines three worker services (`worker-1`, `worker-2`, `worker-3`). This is a
  fixed development/demo topology. It shows that several workers coordinate correctly through MongoDB; it is not
  autoscaling. More workers are added by declaring more services with distinct `WORKER_ID`s.
- Stop with `docker compose down`. Add `-v` to also delete the data volume.

## Demo evidence

Paste this helper block into your shell (bash or zsh) once. Every demo below uses it.

```bash
API=localhost:8000; K='X-API-Key: demo-key-acme'; J='Content-Type: application/json'
post() { curl -s -X POST -H "$K" -H "$J" "$API$1" -d "$2"; }
id_of() { python3 -c 'import sys,json; print(json.load(sys.stdin)["id"])'; }
show() { curl -s -H "$K" "$API/jobs/$1" | python3 -c 'import sys,json; d=json.load(sys.stdin); print({k: d.get(k) for k in ("status","attempts","fence","worker_id","result","canceled_by")}, "errors:", [(e["attempt"], e["worker_id"], e["message"]) for e in d["errors"]])'; }
```

### 1. Normal run

```bash
JOB=$(post /jobs '{"type":"echo","payload":{"hello":"world"}}' | id_of); sleep 2; show $JOB
```

Expected: `{'status': 'succeeded', 'attempts': 1, 'fence': 1, 'worker_id': 'worker-N', 'result': {'hello': 'world'}, 'canceled_by': None} errors: []`

### 2. Worker killed mid-job

```bash
JOB=$(post /jobs '{"type":"sleep","payload":{"seconds":10}}' | id_of); sleep 2; show $JOB   # running on worker-N
docker compose kill -s SIGKILL worker-N                                                    # use the N shown above
sleep 50; show $JOB
docker compose start worker-N
```

Expected after about 45s: `status 'succeeded', attempts 2, fence 2`, a different `worker_id`, and
`errors: [(1, 'worker-N', 'lease expired')]`.
- Nothing is lost. The job is recovered once its 30s lease expires, which is why the wait is long.
- The worker log `docker compose logs worker-1 worker-2 worker-3 | grep expired` shows
  `expired lease settled as pending`.

### 3. Zombie rejected by the fence

Freeze a worker past its lease (SIGSTOP via `pause`), let another worker take the job over, then wake the zombie.

```bash
JOB=$(post /jobs '{"type":"sleep","payload":{"seconds":40}}' | id_of); sleep 3; show $JOB   # running on worker-N, fence 1
docker compose pause worker-N
sleep 40; show $JOB                                    # running on another worker, fence 2, error 'lease expired'
docker compose unpause worker-N
sleep 3; docker compose logs worker-N | grep -E "rejected|lease lost"
sleep 45; show $JOB
```

Expected:
- The zombie logs `write rejected (lost_lease); result discarded ... fence=1` or `lease lost; handler stopped,
  result discarded ... fence=1`.
- The final job is `succeeded` with `fence 2` and the new worker's id. The zombie's result was never written.

### 4. Fair sharing (weights 1 : 1 : 3)

```bash
python3 scripts/demo_fairness.py
```

Submits 150 jobs per demo tenant, all runnable at the same instant, and prints each tenant's share of completions.
Observed on this stack:

```
first 100: {'acme': '21.0%', 'globex': '20.0%', 'initech': '59.0%'}
first 200: {'acme': '19.5%', 'globex': '20.0%', 'initech': '60.5%'}
first 240: {'acme': '20.0%', 'globex': '20.0%', 'initech': '60.0%'}
initech's last job finished at position 249
```

(A fresh-clone run gave 19.6 / 20.0 / 60.4% at 240, with initech done at 251. Expect it to finish at about
claim 250.)

After about claim 250 initech has run out (150 / 0.6), so acme and globex split the rest.

### 5. Retry → DLQ → replay

```bash
JOB=$(post /jobs '{"type":"fail","payload":{"message":"poison"},"max_attempts":3}' | id_of)
sleep 12; show $JOB                                    # dead after exactly 3 runs
curl -s -H "$K" $API/dlq | python3 -m json.tool | grep -E '"id"|"status"|"attempts"'
post /dlq/$JOB/replay '' | python3 -c 'import sys,json; d=json.load(sys.stdin); print(d["status"], d["attempts"], d["fence"], len(d["errors"]))'
curl -s -o /dev/null -w '%{http_code}\n' -X POST -H "$K" $API/dlq/$JOB/replay   # second replay
```

Expected:
- The job is `dead` with `attempts 3` and three `RuntimeError: poison` errors (attempts 1, 2, 3, about 2s and 4s
  apart from the backoff).
- `/dlq` lists it.
- The replay prints `pending 0 3 3`: attempts reset, fence and error history kept. Note that the replay's own
  response shows the fence before the next claim.
- The second replay returns `409`.

### 6. Workflow with a failed parent

```bash
WF=$(post /workflows '{"jobs":[
  {"key":"parent","type":"fail","payload":{"permanent":true}},
  {"key":"on_cancel","type":"echo","depends_on":["parent"],"on_parent_failure":"cancel"},
  {"key":"grandchild","type":"echo","depends_on":["on_cancel"]},
  {"key":"on_hold","type":"echo","depends_on":["parent"],"on_parent_failure":"hold"},
  {"key":"on_continue","type":"echo","depends_on":["parent"],"on_parent_failure":"continue"}]}')
for k in parent on_cancel grandchild on_hold on_continue; do
  printf '%-12s' $k; show $(echo "$WF" | python3 -c "import sys,json; print(json.load(sys.stdin)['jobs']['$k']['id'])"); done
sleep 4
for k in parent on_cancel grandchild on_hold on_continue; do
  printf '%-12s' $k; show $(echo "$WF" | python3 -c "import sys,json; print(json.load(sys.stdin)['jobs']['$k']['id'])"); done
```

Expected after the sleep:

| job | status | note |
|---|---|---|
| `parent` | `dead` | after 1 run (`PermanentError`) |
| `on_cancel` | `canceled` | `canceled_by` = parent id |
| `grandchild` | `canceled` | `canceled_by` = on_cancel id: the cascade is recorded hop by hop |
| `on_hold` | `blocked` | `post /dlq/<parent-id>/replay ''` would release it only if the parent then succeeds |
| `on_continue` | `succeeded` | the failed dependency counts as satisfied |

### Also: cron

```bash
SCHED=$(post /schedules '{"cron":"* * * * *","job":{"type":"echo","payload":{"tick":true}}}' | id_of)
sleep 70; curl -s -H "$K" "$API/jobs?type=echo" | grep -o '"tick":true' | wc -l   # one per minute elapsed
curl -s -o /dev/null -w '%{http_code}\n' -X DELETE -H "$K" $API/schedules/$SCHED  # 204: stop it
```

Missed ticks (for example while all workers are down) produce **one** catch-up job, not one job per missed
interval; the schedule then jumps to its next future time. Within a minute, exactly one job per tick appears (`curl -s -H "$K" "$API/jobs?type=echo" | grep tick`). Its
`worker_id` is whichever of the three workers' maintenance loops won the tick.

## API summary

| Endpoint | Notes |
|---|---|
| `POST /jobs` | 201 new, or 200 when `Idempotency-Key` replays an existing job. Fields: `type`, `payload` (≤ 64 KB), `priority` 0–9, `max_attempts` 1–10, `timeout_seconds`, `run_at` xor `delay_seconds`, optional `depends_on` (existing job ids) + `on_parent_failure` |
| `GET /jobs/{id}`, `GET /jobs?status=&type=&cursor=&limit=` | Tenant-scoped; cursor pagination |
| `POST /jobs/{id}/cancel` | 200 canceled (pending/blocked), 202 cancel requested (running), 409 already finished |
| `POST /workflows` | ≤ 500 jobs with local `key`s; all-or-nothing; 422 with the cycle path |
| `GET /dlq`, `POST /dlq/{id}/replay` | Replay once (CAS); a second replay is 409 |
| `GET /stats` | Per-status counts and total for the caller's tenant |
| `POST /schedules`, `GET /schedules`, `DELETE /schedules/{id}` | Five-field UTC cron |
| `GET /health` | Public; 503 if Mongo is unreachable |

Errors always look like `{"error": {"code", "message", "details"}}`.

## Tests

```bash
make test        # = docker compose --profile test run --build --rm tests
```

- **Always pass `--build`.** Plain `docker compose run` reuses the last built test image and silently runs stale
  code. We hit this: a new test did not appear in the count.
- **What runs:** the tests container runs `ruff check`, `ruff format --check`, `mypy` (strict) and `pytest`
  against the real MongoDB.
- **Isolation:** it uses a separate database (`taskqueue_test`), so the compose workers never touch test jobs.
- **Timings:** short (2s lease, 0.1s backoff base, 1s cap), with condition waits rather than fixed sleeps.

### Requirement → test map

Section numbers are as numbered in the implementation plan. They have not been re-verified against the brief text.

| Requirement | Tests |
|---|---|
| Auth, tenant isolation (4.1) | `test_auth.py` (missing / bad key → 401); `test_isolation.py`; isolation cases in `test_dlq.py`, `test_stats.py`, `test_cron.py::test_schedule_validation_and_isolation`, `test_dag.py::test_workflow_validation_errors` (foreign parent) |
| Priority, delayed jobs (4.2) | `test_priority_delay.py`; `test_fairness.py::test_priority_then_age_within_a_tenant` |
| Idempotent create (4.3) | `test_idempotency.py` (20 concurrent → 1 job); `test_job_dependencies.py::test_idempotency_with_dependencies` |
| Crash recovery (4.4) | `test_crash.py` (real worker subprocess SIGKILLed); `test_shutdown.py` (SIGTERM: requeue, or dead on the final attempt) |
| Cron (4.5) | `test_cron.py` (3 schedulers × 20 ticks → 1 job each; crash between insert and CAS; missed ticks → 1 catch-up) |
| Cancel (4.6) | `test_cancel.py` (pending, running via heartbeat, cancel beats a late success, 409/404) |
| Atomic claim, leases (5.1) | `test_claim.py` (50 claimers × 20 rounds; claim uses the partial index); `test_lease.py`; `test_clock_skew.py` (±60s worker clock) |
| Fencing (5.2) | `test_fencing.py` (zombie takeover; partitioned worker stops; 5 writes × 4 breaches matrix) |
| Weighted fairness (5.3) | `test_fairness.py` (1:1:3 ±5 pts with 6 concurrent claimers; late tenant; idle tenant gets no burst; delayed/blocked-only skipped; single tenant uses all capacity; priority does not beat fairness) |
| Retries, DLQ (5.4) | `test_retry.py` (backoff range/growth/cap, Python = pipeline formula, poison, PermanentError, timeout); `test_dlq.py` (replay once, 20 concurrent replays, last 10 errors); `test_lease.py` (expired lease → backoff / dead) |
| DAG, cascade (5.5) | `test_dag.py` (limits, validation, cycle path, all-or-nothing, missed-wakeup race × 20, two parents × 20, repair sweep); `test_cascade.py` (diamond, hold + replay, continue with two parents, mixed, running descendant); `test_job_dependencies.py` |
| Stats | `test_stats.py` |
| Claim query efficiency (6.x) | `test_claim.py::test_claim_query_uses_index` (explains the real `findAndModify`) |

### Timing-sensitive tests

`test_fairness.py::test_late_tenant_is_not_starved` was flaky until DECISIONS #29 fixed a real tie-break bug. Since
then the fairness file has passed 10 runs in a row. All other timing-sensitive tests have passed on every full-suite
run during development.

| Test | Why it is timing-sensitive | Built-in repetition |
|---|---|---|
| `test_crash.py`, `test_shutdown.py` | Spawn real worker processes and wait (up to 15–20s) for lease expiry or SIGTERM handling | 1 run each |
| `test_fairness.py` | ±5-point tolerance under concurrent claimers; a heavily loaded CI box could skew shares | 1,000 claims; whole file 10× consecutively green after the last fix (DECISIONS #29) |
| `test_lease.py`, `test_fencing.py` | Wait for real 1s / 0.6s lease expiry | Condition waits, ≤ 5s each |
| `test_dag.py::test_concurrent_parent_completion_never_strands_child` | Holds the transaction open 20ms to hit the race | 20 rounds |
| `test_claim.py`, `test_cron.py`, `test_dag.py` (two parents), `test_idempotency.py`, `test_dlq.py` | Concurrency races | 20 rounds or 20 concurrent requests |

## Handler contract

- Handlers are async. CPU-bound code must use `asyncio.to_thread` so the heartbeat keeps the lease alive.
- Built-ins:
  - `echo`;
  - `sleep` (`{"seconds": n}`);
  - `fail` (`{"permanent": true}` → no retry);
  - `flaky` (`{"p": 0.5}`).

  Raise `PermanentError` to fail without retry.
- **At-least-once:** a handler may run more than once. Only the run holding the current fence and a live lease can
  save a result, so side effects outside TaskQueue must be idempotent (e.g. keyed by job id).

## Known limitations and assumptions

- **At-least-once execution.** A handler can run again after a crash, a lost claim reply or a lease loss. Fencing
  guarantees that only the current lease holder can *commit* a result. It does not make *execution* exactly-once:
  a stale worker may still be running its handler when its write is rejected, so external side effects must be
  idempotent (see the contract above).
- **Expired leases are detected lazily** by the next claim pass on that tenant. Recovery takes about lease +
  backoff (~30–35s with the default 30s lease). `/stats` shows the job as `running` until then.
- **Propagation latency.** Children react within about one maintenance interval (~1s) after a parent finishes,
  because the repair sweep is the only propagation path.
- **`hold` under a *canceled* parent stays blocked forever.** Only dead jobs can be replayed. Cancel the held child
  yourself if needed.
- **Fairness counts jobs** (each job is one unit of work, as the brief specifies), not execution time.
  - A worker crash between a claim and its fairness charge leaves that one claim uncharged (no reservation protocol,
    by design).
  - Stale snapshots can skew one round by up to the number of workers.
  - Idle tenants are probed on every pick, and all charges serialize on one small document. Fine for a few
    tenants; the scaling path is in ARCHITECTURE.md.
- **Single-node replica set.** It is there for transactions, not availability. A Mongo outage pauses the system:
  workers and the API back off and recover, but nothing runs meanwhile.
- **Demo keys only.** API keys come from `.env` and are stored as SHA-256 hashes. There is no key rotation, rate
  limiting or TLS in this deployment (see the threat note below).
- **Concurrency tests mostly use asyncio tasks in one process.** The cron test uses three separate DB clients in
  one process. The crash and shutdown tests use real worker processes. The DB-level races are the same either way.

## Threat note

Each statement below was checked against the code and the tests named.

| # | Threat | Status | What the implementation does, and its limits |
|---|---|---|---|
| 1 | **Queue flood / huge payloads** | Partially defended | `payload` is capped at 64 KB (JSON-encoded, checked in `JobCreate`), and other fields are bounded (`type` ≤ 100 chars, `priority` 0–9, `max_attempts` 1–10, `timeout_seconds` ≤ 3600). SFQ keeps each tenant's weighted share of *execution*, so one tenant's backlog cannot starve others (`test_fairness`). There is **no submission rate limit and no per-tenant quota**: a tenant can still fill storage and use API capacity. A workflow request can carry 500 × 64 KB payloads; there is no overall request-size limit beyond server defaults |
| 2 | **ID guessing** | Defended | Every lookup filters by the tenant from the API key. Another tenant's id, a nonexistent id and a malformed id all return the same `404 {"code":"not_found","message":"job not found"}` (get, cancel, replay), so existence is not revealed. As a workflow parent, a foreign id and a nonexistent id get the same 422 message (`test_isolation`, `test_dlq`, `test_dag`). Ids are ObjectIds, which are not secret but carry no access |
| 3 | **Huge / deep workflow or hidden cycle** | Partially defended | Bounded: ≤ 500 jobs per workflow, ≤ 500 `depends_on` entries per job, so ≤ 250,000 edges per request; validation is Kahn's algorithm, O(V + E), and any cycle (including self-dependency) is rejected with its path (`test_dag`). A hidden cycle across requests is impossible: external parents must already exist, and existing jobs never gain new parents. **Not bounded:** chaining workflows through existing parents makes depth and total graph size unbounded across requests, and one cascade BFS in the sweep traverses the whole affected subgraph. Each sweep pass starts from at most 200 jobs, but a single cascade is not size-capped |
| 4 | **Poison job** | Defended | `max_attempts` (1–10, default 3) with exponential backoff; attempts are counted at claim time, so crashes and lease expiries count too. Then `dead` (the DLQ), keeping the last 10 errors. `PermanentError` skips retries; `timeout_seconds` bounds each run (`test_retry`, `test_dlq`, `test_lease`) |
| 5 | **Client retry duplicates** | Defended (when the client sends a key) | `Idempotency-Key` is unique per tenant (unique index). 20 concurrent requests with one key create exactly one job: one 201, the rest 200 with the same job, including jobs with dependencies (`test_idempotency`, `test_job_dependencies`). Limits: retries **without** a key create duplicates, and a reused key returns the original job even if the new request body differs (bodies are not compared) |
| 6 | **Slow, frozen or disconnected worker** | Defended for results; execution is at-least-once | A job is held through a lease renewed by heartbeats every LEASE/3. Every worker write requires the current fence, `status:"running"` and `lease_until > $$NOW` (`test_fencing` matrix: 5 writes × 4 breaches). An expired lease is retried by the next claim pass with a new fence, so a frozen worker's late result is rejected (zombie demo). A worker that cannot reach the DB stops its own handler after one lease without a successful heartbeat (`test_partitioned_worker_stops_its_handler`). **Semantics: at-least-once execution, at-most-one committed result.** The handler may run twice (old and new worker overlap), so side effects outside TaskQueue must be idempotent |
| 7 | **Wrong clock** | Partially defended | Worker clocks don't matter. Lease start/end, retry times and the claim's eligibility test use MongoDB's `$$NOW`; `run_at` and cron times use the server's `hello.localTime`; handler timeouts use the worker's monotonic clock (`test_clock_skew`: ±60s worker skew has no effect). **Not defended:** a wrong MongoDB server clock. Every time decision follows it, so a server clock jump would expire leases or fire delayed jobs early or late |
| 8 | **Stolen API key** | Not defended after theft | Keys are stored only as unsalted SHA-256 hashes, so their safety at rest depends on keys being long and random (the demo keys in `.env.example` are not, and are for local use only). Keys are not in the code or Docker images. A stolen key gives full access to that tenant until an operator changes its hash in the database: there is **no rotation, expiry, revocation endpoint, rate limiting or TLS** in this deployment. Other tenants are unaffected |
| 9 | **Cron creating many jobs** | Partially defended | Each schedule creates at most one job per tick: the unique `(schedule_id, tick)` index plus a compare-and-set, even with all workers racing and across crashes (`test_cron`). After downtime it creates **one** catch-up job, then jumps to the next future tick. Cron granularity is one minute, so a schedule creates at most one job per minute. **Not bounded:** the number of schedules per tenant, so many schedules can still create many jobs |

## Compliance status

These are the author's assessment from the code and tests. Where a row cites the brief, the wording is as quoted
by the author; the other rows have not been checked against the brief text.

| Requirement (plan numbering) | Status | Evidence / note |
|---|---|---|
| 4.1 Auth and tenant isolation | Met | `api/deps.py`; `test_auth`, `test_isolation`, isolation cases in `test_dlq`, `test_stats`, `test_cron`, `test_dag` |
| 4.2 Priority and delayed jobs | Met | claim index sort; `test_priority_delay`, `test_fairness::test_priority_then_age_within_a_tenant` |
| 4.3 Idempotent create | Met | unique index; `test_idempotency`, `test_job_dependencies` |
| 4.4 Crash recovery | Met | leases + claim pass; `test_crash`, `test_shutdown`, kill demo |
| 4.5 Cron | Met | insert-then-CAS; `test_cron`. Caveat: the concurrency test uses three DB clients in one process, not three processes |
| 4.6 Cancel | Met | `test_cancel`, `test_cascade::test_running_descendant_gets_cancel_requested_and_worker_acks` |
| 5.1 Atomic claim and leases | Met | `services/claim.py`; `test_claim`, `test_lease`, `test_clock_skew` |
| 5.2 Fencing | Met | `services/fencing.py`; `test_fencing`, zombie demo |
| 5.3 Weighted fairness | Met | Brief: "Count each job as one unit of work." SFQ over job counts; `test_fairness` + three-worker shares (DECISIONS.md). Execution cost is not weighted, which matches the requirement (DSA.md) |
| 5.4 Retries and DLQ | Met | `test_retry`, `test_dlq` |
| 5.5 Workflows and failure policies | Met | Brief, `hold`: "the child stays blocked. If the parent is replayed and then succeeds, the child continues." Implemented and tested (`test_cascade::test_hold_waits_for_replay_and_success`). Replay applies to dead jobs only (§5.4), so a `hold` child under a *canceled* parent stays blocked; this matches the quoted wording |
| Execution semantics | At-least-once | Fencing guarantees one committed result, not one execution (threat note #6) |
| Claim query efficiency | Met | DSA.md explain output; `test_claim::test_claim_query_uses_index` |
