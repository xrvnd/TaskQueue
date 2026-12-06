from enum import StrEnum


class JobStatus(StrEnum):
    BLOCKED = "blocked"
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    DEAD = "dead"
    CANCELED = "canceled"


class FailurePolicy(StrEnum):
    CANCEL = "cancel"
    HOLD = "hold"
    CONTINUE = "continue"


TERMINAL = frozenset({JobStatus.SUCCEEDED, JobStatus.DEAD, JobStatus.CANCELED})
