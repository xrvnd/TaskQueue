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

Crash demo: `docker compose kill -s SIGKILL worker-2`. Its job is re-run elsewhere after its lease expires.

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
