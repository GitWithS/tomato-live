"""Worker loop on REAL Postgres: handlers, reschedules, failures, crash recovery, fencing, many workers."""

import asyncio
import json
import os
import signal
import subprocess
import sys

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.jobs.queue import ClaimedJob, claim, enqueue
from app.jobs.worker import HANDLERS, JobContext, Worker
from tests.conftest import TEST_DATABASE_URL, TEST_REDIS_URL, make_settings


@pytest.fixture
def ctx(db, redis_client) -> JobContext:
    return JobContext(engine=db, redis=redis_client, settings=make_settings())


async def add(db: AsyncEngine, kind: str, payload: dict | None = None) -> int:
    async with db.begin() as conn:
        job_id = await enqueue(conn, kind, payload or {})
    assert job_id is not None
    return job_id


async def job_row(db: AsyncEngine, job_id: int) -> dict:
    async with db.connect() as conn:
        row = (await conn.execute(text("SELECT * FROM jobs WHERE id = :id"), {"id": job_id})).mappings().one()
        return dict(row)


async def count_users(db: AsyncEngine, name: str) -> int:
    async with db.connect() as conn:
        return (
            await conn.execute(text("SELECT count(*) FROM users WHERE name = :n"), {"n": name})
        ).scalar_one()


async def write_effect(ctx: JobContext, conn: AsyncConnection, job: ClaimedJob) -> float | None:
    """A handler with a visible database effect, written in the worker's transaction."""
    await conn.execute(
        text("INSERT INTO users (role, name) VALUES ('customer', :n)"), {"n": job.payload["name"]}
    )
    return None


async def test_noop_handler_is_registered():
    assert "noop" in HANDLERS


async def test_worker_runs_handler_and_completes_job(db, ctx):
    job_id = await add(db, "effect", {"name": "done-1"})
    worker = Worker(ctx, {"effect": write_effect}, worker_id="w1")
    assert await worker.run_once() == 1
    assert (await job_row(db, job_id))["status"] == "done"
    assert await count_users(db, "done-1") == 1


async def test_handler_returning_delay_reschedules(db, ctx):
    async def not_yet(ctx, conn, job):
        return 30.0

    job_id = await add(db, "wait")
    await Worker(ctx, {"wait": not_yet}).run_once()
    row = await job_row(db, job_id)
    assert row["status"] == "queued" and row["reschedules"] == 1 and row["attempts"] == 0


async def test_failing_handler_rolls_back_and_retries_later(db, ctx):
    async def half_then_crash(ctx, conn, job):
        await write_effect(ctx, conn, job)
        raise RuntimeError("boom")

    job_id = await add(db, "bad", {"name": "half"})
    await Worker(ctx, {"bad": half_then_crash}).run_once()
    row = await job_row(db, job_id)
    assert row["status"] == "queued" and row["attempts"] == 1 and "RuntimeError: boom" in row["last_error"]
    assert await count_users(db, "half") == 0  # the half-done work was rolled back


async def test_unknown_kind_fails_instead_of_crashing_the_worker(db, ctx):
    job_id = await add(db, "mystery")
    good_id = await add(db, "effect", {"name": "still-runs"})
    await Worker(ctx, {"effect": write_effect}).run_once()
    assert "no handler" in (await job_row(db, job_id))["last_error"]
    assert (await job_row(db, good_id))["status"] == "done"  # one bad job does not block others


async def test_restarted_worker_recovers_a_crashed_workers_job(db, ctx):
    job_id = await add(db, "effect", {"name": "recovered"})
    await claim(db, "worker-that-crashed")  # claimed, then the process died: nothing completed it
    async with db.begin() as conn:  # time passes: the lease runs out
        await conn.execute(
            text("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = :id"),
            {"id": job_id},
        )
    assert await Worker(ctx, {"effect": write_effect}, worker_id="new").run_once() == 1
    row = await job_row(db, job_id)
    assert row["status"] == "done" and row["attempts"] == 1 and row["locked_by"] == "new"
    assert await count_users(db, "recovered") == 1  # the work happened exactly once


async def test_job_whose_lease_is_stolen_mid_run_leaves_no_effect(db, ctx):
    """A worker freezes past its lease, another worker takes over: the first one's work must vanish."""

    async def slow_then_write(ctx, conn, job):
        await write_effect(ctx, conn, job)
        async with ctx.engine.begin() as other:  # meanwhile: lease expires and worker w2 reclaims the job
            await other.execute(
                text("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1s' WHERE id = :id"),
                {"id": job.id},
            )
        assert len(await claim(ctx.engine, "w2")) == 1
        return None

    job_id = await add(db, "slow", {"name": "stolen"})
    await Worker(ctx, {"slow": slow_then_write}, worker_id="w1").run_once()
    row = await job_row(db, job_id)
    assert row["status"] == "running" and row["locked_by"] == "w2" and row["attempts"] == 1
    assert await count_users(db, "stolen") == 0  # fenced: w1's insert rolled back with its completion


async def test_many_workers_process_every_job_exactly_once(db, ctx):
    for i in range(40):
        await add(db, "effect", {"name": "batch"})
    workers = [Worker(ctx, {"effect": write_effect}, worker_id=f"w{i}", concurrency=3) for i in range(5)]
    while sum(await asyncio.gather(*(w.run_once() for w in workers))):
        pass
    assert await count_users(db, "batch") == 40
    async with db.connect() as conn:
        statuses = (await conn.execute(text("SELECT status, count(*) FROM jobs GROUP BY status"))).all()
    assert statuses == [("done", 40)]


async def test_run_loop_picks_up_new_work_and_stops_cleanly(db, ctx):
    stop = asyncio.Event()
    worker = Worker(ctx, {"effect": write_effect}, poll_seconds=0.05)
    task = asyncio.create_task(worker.run(stop))
    job_id = await add(db, "effect", {"name": "live"})
    for _ in range(100):
        if (await job_row(db, job_id))["status"] == "done":
            break
        await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(task, timeout=2)
    assert (await job_row(db, job_id))["status"] == "done"


async def test_run_loop_survives_a_database_error(db, ctx, monkeypatch):
    calls = {"n": 0}
    real_run_once = Worker.run_once

    async def flaky(self):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ConnectionError("database restarting")
        return await real_run_once(self)

    monkeypatch.setattr(Worker, "run_once", flaky)
    stop = asyncio.Event()
    task = asyncio.create_task(Worker(ctx, {"effect": write_effect}, poll_seconds=0.05).run(stop))
    job_id = await add(db, "effect", {"name": "after-error"})
    for _ in range(100):
        if (await job_row(db, job_id))["status"] == "done":
            break
        await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(task, timeout=2)
    assert calls["n"] >= 2 and (await job_row(db, job_id))["status"] == "done"


def test_worker_process_starts_with_all_handlers_registered():
    """Regression: the real entry point must register every handler module (not only those in worker.py)."""
    env = {**os.environ, "DATABASE_URL": TEST_DATABASE_URL, "REDIS_URL": TEST_REDIS_URL, "LOG_LEVEL": "INFO"}
    proc = subprocess.Popen(  # noqa: S603 - fixed argv
        [sys.executable, "-m", "app.jobs"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        started = json.loads(proc.stdout.readline())  # type: ignore[union-attr]
    finally:
        proc.send_signal(signal.SIGINT)
        output, _ = proc.communicate(timeout=10)
    assert started["event"] == "worker_started"
    assert {"noop", "presence_sweep"} <= set(started["kinds"])
    assert proc.returncode == 0 and "worker_stopped" in output
