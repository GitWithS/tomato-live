"""Test fixtures. Tests use REAL Postgres and Redis (CLAUDE.md section 9)."""

import asyncio
import os
import subprocess
import sys
from collections.abc import AsyncIterator

import asyncpg
import pytest
from asgi_lifespan import LifespanManager
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.core.config import Settings
from app.jobs.worker import JobContext
from app.main import create_app
from app.riders.presence import POSITIONS_KEY

# Tests get their OWN database: they TRUNCATE tables, and a running dev worker must never see test jobs.
TEST_DATABASE_URL = os.getenv(
    "TEST_DATABASE_URL", "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato_test"
)
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL", "redis://localhost:6379/15")


def make_settings(**overrides: object) -> Settings:
    base: dict[str, object] = {
        "app_env": "test",
        "database_url": TEST_DATABASE_URL,
        "redis_url": TEST_REDIS_URL,
        "health_check_timeout_seconds": 1.0,
        "jwt_secret": "test-secret-" + "x" * 40,
    }
    base.update(overrides)
    return Settings(_env_file=None, **base)  # type: ignore[call-arg]


def ensure_test_database(url: str) -> None:
    """Refuse to run against a non-test database, and create the test database if it is missing."""
    target = make_url(url)
    if "test" not in (target.database or ""):
        pytest.exit(
            f"Refusing to run tests against database {target.database!r}: its name must contain 'test'"
        )

    async def create() -> None:
        conn = await asyncpg.connect(
            user=target.username,
            password=target.password,
            host=target.host,
            port=target.port or 5432,
            database="postgres",
        )
        try:
            if not await conn.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", target.database):
                await conn.execute(f'CREATE DATABASE "{target.database}"')
        except asyncpg.DuplicateDatabaseError:
            pass  # another test run created it a moment ago
        finally:
            await conn.close()

    asyncio.run(create())


@pytest.fixture(scope="session", autouse=True)
def migrated_database() -> None:
    """Bring the test database to the latest schema once per test run."""
    ensure_test_database(TEST_DATABASE_URL)
    env = {**os.environ, "DATABASE_URL": TEST_DATABASE_URL}
    result = subprocess.run(  # noqa: S603 - fixed argv
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr


async def client_for(app: FastAPI) -> AsyncIterator[AsyncClient]:
    async with LifespanManager(app):
        transport = ASGITransport(app=app, raise_app_exceptions=False)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            yield client


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    async for c in client_for(create_app(make_settings())):
        yield c


@pytest.fixture
async def db() -> AsyncIterator[AsyncEngine]:
    """Direct database access for assertions; tables are emptied before each test that uses it."""
    engine = create_async_engine(TEST_DATABASE_URL)
    async with engine.begin() as conn:
        await conn.execute(text("TRUNCATE users, webhook_events, jobs CASCADE"))
    yield engine
    await engine.dispose()


@pytest.fixture
async def redis_client() -> AsyncIterator[Redis]:
    """Direct Redis access (test database 15), flushed before each test that uses it."""
    client = Redis.from_url(TEST_REDIS_URL, decode_responses=True)
    await client.flushdb()
    yield client
    await client.aclose()


# ---------- dispatch world: shared by test_dispatch.py and test_offers.py ----------

DISPATCH_NEAR = {"lat": 12.9716, "lng": 77.5946}
DISPATCH_SETTINGS = make_settings(eval_enabled=True)


@pytest.fixture
async def world(db, redis_client):
    """One restaurant at DISPATCH_NEAR, one customer, five riders (capacity 1) with no position yet."""
    async for c in client_for(create_app(DISPATCH_SETTINGS)):
        body = {"riders": 5, "restaurants": 1, "customers": 1, "near": DISPATCH_NEAR, "rider_capacity": 1}
        actors = (await c.post("/api/eval/actors", json=body)).json()
        async with db.begin() as conn:
            await conn.execute(
                text("UPDATE restaurants SET lat = :lat, lng = :lng"),
                {"lat": DISPATCH_NEAR["lat"], "lng": DISPATCH_NEAR["lng"]},
            )
        await redis_client.delete(POSITIONS_KEY)  # each test places its riders explicitly
        ctx = JobContext(engine=db, redis=redis_client, settings=DISPATCH_SETTINGS)
        yield c, actors, db, redis_client, ctx
