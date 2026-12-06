from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from taskqueue.api.errors import install_error_handlers
from taskqueue.api.routes import dlq, health, jobs, schedules, stats, workflows
from taskqueue.core.config import get_settings
from taskqueue.core.db import connect


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    client, db = connect(get_settings())
    app.state.db = db
    yield
    await client.close()


def create_app() -> FastAPI:
    app = FastAPI(title="TaskQueue", lifespan=lifespan)
    install_error_handlers(app)
    app.include_router(health.router)
    app.include_router(jobs.router)
    app.include_router(dlq.router)
    app.include_router(stats.router)
    app.include_router(workflows.router)
    app.include_router(schedules.router)
    return app


app = create_app()
