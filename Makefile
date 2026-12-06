.PHONY: check up test

check:
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy
	docker compose --profile test run --build --rm tests

up:
	docker compose up --build

test:
	docker compose --profile test run --build --rm tests
