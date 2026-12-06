# TaskQueue

Multi-tenant distributed job scheduler: Python 3.12, FastAPI, MongoDB 7 (single-node replica set), Docker Compose.
Design: [ARCHITECTURE.md](ARCHITECTURE.md) · evidence: [DSA.md](DSA.md) · AI corrections: [DECISIONS.md](DECISIONS.md).

## Run

```bash
cp .env.example .env
docker compose up --build          # mongo, seed (once), api on :8000, worker-1..3
curl localhost:8000/health
curl -X POST localhost:8000/jobs -H 'X-API-Key: demo-key-acme' -H 'Content-Type: application/json' \
     -d '{"type":"echo","payload":{"hello":"world"}}'
```

Crash demo: `docker compose kill -s SIGKILL worker-2`. Its job is re-run on another worker once the lease expires.
With the default `LEASE_SECONDS=30` that takes about 30–35s plus the job's own runtime (measured: a 5s `sleep` job
finished 36s after the kill, attempts=2, fence=2). It has not hung.

Graceful stop: `docker compose stop worker-1` lets the current job finish within `SHUTDOWN_GRACE` (20s). Past that the
job is handed back with a fenced release, and the container exits 0 before Compose's 30s `stop_grace_period`.
The interrupted run stays counted as an attempt. With attempts left the job goes back to `pending`; on its final
attempt it goes to `dead` with the error "released on worker shutdown", so a job never runs more than `max_attempts`
times.

`docker compose up --build --wait` returns once Mongo and the API are healthy (the API healthcheck calls `/health`).

## Workflows and schedules

```bash
curl -X POST localhost:8000/workflows -H 'X-API-Key: demo-key-acme' -H 'Content-Type: application/json' -d '{
  "jobs": [
    {"key": "extract", "type": "echo"},
    {"key": "transform", "type": "echo", "depends_on": ["extract"]},
    {"key": "load", "type": "echo", "depends_on": ["transform"], "on_parent_failure": "continue"}
  ]}'
curl -X POST localhost:8000/schedules -H 'X-API-Key: demo-key-acme' -H 'Content-Type: application/json' \
     -d '{"cron": "* * * * *", "job": {"type": "echo", "payload": {"tick": true}}}'
```

- `depends_on` entries are keys of the same workflow or ids of existing jobs of the same tenant. `POST /jobs` also
  accepts `depends_on` (existing job ids only) and `on_parent_failure`. It goes through the same one-job workflow
  transaction, so the semantics are identical.
- `on_parent_failure` is `cancel` (default), `hold` or `continue`.
- Cron is five-field UTC. Cron ticks and dependency propagation run in each worker's maintenance loop
  (`MAINTENANCE_INTERVAL`, default 1s); there is no separate scheduler service.

## Tests

```bash
make test        # = docker compose --profile test run --build --rm tests
```

Always pass `--build`. Plain `docker compose run` reuses the last built test image, so it silently runs stale code
(we hit this: a new test did not appear in the count). The tests container runs ruff, `ruff format --check`, mypy and
pytest against the real Mongo. It uses a separate database (`taskqueue_test`), so the compose workers never touch test
jobs, and short timings (2s lease, 0.1s backoff base, 1s cap).

## Handler contract

- Handlers are async. CPU-bound code must use `asyncio.to_thread` so the heartbeat keeps the lease alive.
- Built-ins: `echo`, `sleep` (`{"seconds": n}`), `fail` (`{"permanent": true}` → no retry), `flaky` (`{"p": 0.5}`).
  Raise `PermanentError` to fail without retry.
- **At-least-once:** a handler may run more than once. Only the run holding the current fence and a live lease can
  save a result, so side effects outside TaskQueue must be idempotent (e.g. keyed by job id).

## Known limitations

- **Propagation latency.** Children react within about one maintenance interval (~1s) after a parent finishes,
  because the repair sweep is the only propagation path.
- **`hold` under a *canceled* parent stays blocked forever.** Only dead jobs can be replayed. Cancel the held child
  yourself if needed.

- **Expired leases are detected lazily** by the next claim pass on that tenant. Recovery time ≈ lease + backoff.
- **Fairness counts jobs, not cost.** A worker crash between a claim and its fairness charge leaves that one claim
  uncharged (no reservation protocol, by design). Stale snapshots can skew one round by up to the number of workers.
- **Idle tenants are probed on every pick** (one index probe each), because they sort first. Fine for a few tenants;
  the scaling path is in DECISIONS.md.
- **`/stats` shows an expired lease as `running`** until the next claim pass on that tenant settles it.
- **Concurrency tests use asyncio tasks in one process**; only the crash test uses real worker processes. The
  DB-level races are the same either way.
