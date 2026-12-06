from typing import Any


def backoff(attempt: int, base: float, cap: float, u: float) -> float:
    """Seconds to wait after the `attempt`-th run failed; `u` is uniform in [0, 1)."""
    return min(cap, base * 2.0 ** (attempt - 1)) * (0.5 + 0.5 * u)


def backoff_ms_expr(attempt: Any, base: float, cap: float) -> dict[str, Any]:
    """The same formula as `backoff`, as an aggregation expression evaluated inside an update."""
    raw = {"$min": [cap, {"$multiply": [base, {"$pow": [2, {"$subtract": [attempt, 1]}]}]}]}
    jitter = {"$add": [0.5, {"$multiply": [0.5, {"$rand": {}}]}]}
    return {"$toLong": {"$multiply": [1000, raw, jitter]}}
