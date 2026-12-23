# Recipes start with ">" instead of a TAB, so copy-paste can't break them.
.RECIPEPREFIX = >
.PHONY: up down install dev worker migrate test lint fmt

up:
> docker compose up -d --wait

down:
> docker compose down

install:
> python3.12 -m venv .venv && .venv/bin/pip install --upgrade pip && .venv/bin/pip install -e '.[dev]'

dev:
> .venv/bin/uvicorn app.main:app --reload --port 8000

worker:
> .venv/bin/python -m app.jobs.worker

migrate:
> .venv/bin/alembic upgrade head

test:
> .venv/bin/pytest -q

lint:
> .venv/bin/ruff check . && .venv/bin/ruff format --check .

fmt:
> .venv/bin/ruff format . && .venv/bin/ruff check --fix .
