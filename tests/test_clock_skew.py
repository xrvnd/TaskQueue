from datetime import UTC, datetime, timedelta

import pytest
import time_machine

from taskqueue.core.clock import db_now
from taskqueue.core.config import Settings
from taskqueue.core.db import Db
from tests.helpers import claim_run, get, make_job


@pytest.mark.parametrize("skew", [60, -60])
async def test_worker_clock_skew_does_not_move_db_times(
    db: Db, tenant: str, settings: Settings, skew: int
) -> None:
    with time_machine.travel(datetime.now(UTC) + timedelta(seconds=skew), tick=True):
        # The worker's wall clock is really off...
        assert abs((datetime.now(UTC) - await db_now(db)).total_seconds() - skew) < 2

        job_id = await make_job(db, tenant)
        job = await claim_run(db, tenant, "skewed", settings)
        assert job is not None and job.id == job_id

    doc = await get(db, job_id)
    true_now = await db_now(db)
    # ...yet run_at and the lease follow the DB clock only.
    assert abs((doc["run_at"] - true_now).total_seconds()) < 2
    lease = (doc["lease_until"] - doc["updated_at"]).total_seconds()
    assert lease == pytest.approx(settings.lease_seconds, abs=0.01)
