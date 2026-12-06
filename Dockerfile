FROM python:3.12-slim AS base
COPY --from=ghcr.io/astral-sh/uv:0.13 /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1
RUN useradd --create-home --uid 1000 app && mkdir /app && chown app /app
USER app
WORKDIR /app
COPY --chown=app pyproject.toml uv.lock .python-version ./

FROM base AS test
RUN uv sync --frozen --no-install-project
COPY --chown=app taskqueue ./taskqueue
COPY --chown=app tests ./tests
COPY --chown=app scripts ./scripts
RUN uv sync --frozen
CMD ["sh", "-c", "ruff check . && ruff format --check . && mypy && pytest -q"]

FROM base AS runtime
RUN uv sync --frozen --no-dev --no-install-project
COPY --chown=app taskqueue ./taskqueue
RUN uv sync --frozen --no-dev
CMD ["uvicorn", "taskqueue.api.app:app", "--host", "0.0.0.0", "--port", "8000"]
