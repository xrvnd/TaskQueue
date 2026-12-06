"""Fair-sharing demo against a running stack (stdlib only: run with the host's python3).

Submits 150 echo jobs to each demo tenant (weights acme 1, globex 1, initech 3), all with the same
run_at so no tenant gets a head start, waits for them to finish, then prints each tenant's share
of the first N completions. Expected about 20% / 20% / 60% until initech runs out (~claim 250).
"""

import json
import os
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

API = os.environ.get("API", "http://localhost:8000")
KEYS = {"acme": "demo-key-acme", "globex": "demo-key-globex", "initech": "demo-key-initech"}
PER_TENANT = 150


def call(method: str, path: str, key: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"{API}{path}", data, method=method)
    req.add_header("X-API-Key", key)
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req) as resp:
        return json.loads(resp.read())


def main() -> None:
    run_at = (datetime.now(UTC) + timedelta(seconds=20)).isoformat()
    tag = f"fair-{int(time.time())}"
    body = {"type": "echo", "payload": {"demo": tag}, "run_at": run_at}
    with ThreadPoolExecutor(16) as pool:
        ids = list(
            pool.map(
                lambda key: (key, call("POST", "/jobs", key, body)["id"]),
                [k for k in KEYS.values() for _ in range(PER_TENANT)],
            )
        )
    print(f"submitted {len(ids)} jobs, all runnable at {run_at}; waiting for them to finish...")

    done: list[tuple[str, str]] = []
    while len(done) < len(ids):
        time.sleep(3)
        with ThreadPoolExecutor(16) as pool:
            jobs = list(pool.map(lambda kv: (kv[0], call("GET", f"/jobs/{kv[1]}", kv[0])), ids))
        done = [(j["updated_at"], j["tenant_id"]) for _, j in jobs if j["status"] == "succeeded"]
        print(f"  {len(done)}/{len(ids)} succeeded")
    order = [tenant for _, tenant in sorted(done)]
    print("share of the first N completions (expected ~20 / 20 / 60):")
    for n in (100, 200, 240):
        shares = {t: f"{100 * order[:n].count(t) / n:.1f}%" for t in KEYS}
        print(f"  first {n}: {shares}")
    print(f"initech's last job finished at position {len(order) - order[::-1].index('initech')}")


if __name__ == "__main__":
    main()
