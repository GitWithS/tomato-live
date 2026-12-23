"""Crash and recovery with REAL worker processes: kill -9 mid-job, crash with an open offer, two workers.

These tests start `python` worker processes against the test database, kill them with SIGKILL (no clean-up
code can run), start new ones, and check that work finishes exactly once and the audit stays clean.
"""

import asyncio
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Awaitable, Callable

import pytest
from sqlalchemy import text

from app.audit.checks import run_audit
from app.auth.tokens import issue_token
from app.jobs.queue import enqueue
from tests.conftest import DISPATCH_SETTINGS as SETTINGS
from tests.conftest import TEST_DATABASE_URL, TEST_REDIS_URL
from tests.dispatch_support import auth, make_due, offers, place, ready_order, rider, sql

LEASE_SECONDS = 5  # the shortest lease the settings allow: a killed worker's job is free again after 5 s
WORKER_CODE = "import asyncio, tests.crash_handlers; from app.jobs.worker import amain; asyncio.run(amain())"
ADMIN = issue_token(
    uuid.uuid4(), "admin", secret=SETTINGS.jwt_secret, issuer=SETTINGS.jwt_issuer, ttl_seconds=600
)


@pytest.fixture
def spawn_worker():
    """Start real worker processes; whatever is still running at the end of the test is killed."""
    procs: list[tuple[subprocess.Popen, object]] = []

    def start(**extra_env: str) -> subprocess.Popen:
        log = tempfile.TemporaryFile(mode="w+")  # noqa: SIM115 - closed in the fixture's clean-up
        env = {
            **os.environ,
            "DATABASE_URL": TEST_DATABASE_URL,
            "REDIS_URL": TEST_REDIS_URL,
            "JOB_LEASE_SECONDS": str(LEASE_SECONDS),
            "WORKER_POLL_SECONDS": "0.1",
            "LOG_LEVEL": "INFO",
            **extra_env,
        }
        proc = subprocess.Popen(  # noqa: S603 - fixed argv
            [sys.executable, "-c", WORKER_CODE], env=env, stdout=log, stderr=subprocess.STDOUT
        )
        proc.log = log  # type: ignore[attr-defined]
        procs.append((proc, log))
        return proc

    yield start
    for proc, log in procs:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)
        log.close()  # type: ignore[attr-defined]


async def until(check: Callable[[], Awaitable[bool]], seconds: float, what: str) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if await check():
            return
        await asyncio.sleep(0.1)
    raise AssertionError(f"timed out after {seconds} s waiting for: {what}")


async def scalar(db, query: str, **params):
    async with db.connect() as conn:
        return (await conn.execute(text(query), params)).scalar()


def worker_id(proc: subprocess.Popen) -> str | None:
    """The worker id from the process's own `worker_started` log line (None until it has started)."""
    proc.log.seek(0)  # type: ignore[attr-defined]
    for line in proc.log.read().splitlines():  # type: ignore[attr-defined]
        if '"worker_started"' in line:
            return json.loads(line)["worker_id"]
    return None


def kill_9(proc: subprocess.Popen) -> None:
    proc.send_signal(signal.SIGKILL)  # no finally blocks, no clean shutdown: a real crash
    proc.wait(timeout=10)
    assert proc.returncode == -signal.SIGKILL


async def test_job_of_a_killed_worker_is_finished_exactly_once_by_a_new_worker(
    db, redis_client, spawn_worker
):
    name = f"probe-{uuid.uuid4()}"
    async with db.begin() as conn:
        job_id = await enqueue(conn, "crash_probe", {"name": name})

    first = spawn_worker()
    running = "SELECT status = 'running' FROM jobs WHERE id = :id"
    await until(lambda: scalar(db, running, id=job_id), 20, "worker 1 to claim the job")
    await asyncio.sleep(0.5)  # it has written its effect and is now 'hanging' inside the transaction
    kill_9(first)

    users = "SELECT count(*) FROM users WHERE name = :n"
    assert await scalar(db, users, n=name) == 0  # the half-done work died with the connection
    assert await scalar(db, "SELECT status FROM jobs WHERE id = :id", id=job_id) == "running"

    started = time.monotonic()
    spawn_worker()  # a fresh worker; it may only take the job once the dead worker's lease has expired
    done = "SELECT status = 'done' FROM jobs WHERE id = :id"
    await until(lambda: scalar(db, done, id=job_id), LEASE_SECONDS + 15, "worker 2 to finish the job")

    assert await scalar(db, users, n=name) == 1  # the effect happened exactly once
    async with db.connect() as conn:
        job = (
            await conn.execute(text("SELECT attempts, last_error FROM jobs WHERE id = :id"), {"id": job_id})
        ).one()
    assert job.attempts == 1 and job.last_error == "lease expired"
    assert time.monotonic() - started < LEASE_SECONDS + 15


async def test_crash_with_an_open_offer_still_times_out_and_moves_to_the_next_rider(world, spawn_worker):
    c, actors, db, redis, _ = world
    first, second = actors["riders"][0], actors["riders"][1]
    await place(redis, first["id"], 300)
    await place(redis, second["id"], 700)
    order_id = await ready_order(c, actors, db)

    worker = spawn_worker()
    has_offer = "SELECT count(*) = 1 FROM dispatch_offers WHERE order_id = :id"
    await until(lambda: scalar(db, has_offer, id=order_id), 20, "the first offer")
    kill_9(worker)  # crash while the offer is open; its timeout job is safe in Postgres

    [offer] = await offers(db, order_id)
    assert offer["rider_id"] == first["id"] and offer["status"] == "PENDING"
    assert (await run_audit(db))["ok"]  # an open offer with a live timeout job is a healthy state
    await make_due(db, offer["id"])  # jump past the 30 s instead of waiting

    spawn_worker()
    second_offer = "SELECT count(*) = 2 FROM dispatch_offers WHERE order_id = :id"
    await until(lambda: scalar(db, second_offer, id=order_id), 20, "the new worker to re-dispatch")
    expired, current = await offers(db, order_id)
    assert expired["status"] == "EXPIRED" and current["rider_id"] == second["id"]
    assert (await rider(db, first["id"]))["reserved"] == 0
    assert (await run_audit(db))["ok"]


async def test_two_workers_many_orders_accepts_rejects_cancels_deliveries_audit_clean(world, spawn_worker):
    """Two real worker processes, 8 orders, 5 riders (capacity 2). Rider 0 rejects everything."""
    c, actors, db, redis, _ = world
    riders = actors["riders"]
    await sql(db, "UPDATE riders SET capacity = 2")
    for i, r in enumerate(riders):
        await place(redis, r["id"], 200 + 150 * i)  # rider 0 is always the nearest
    orders = [await ready_order(c, actors, db) for _ in range(8)]
    # Hold the 8 dispatch jobs until BOTH workers are up, then release them all at once. Each worker
    # takes one job at a time, so they really share the work (otherwise the first to start drains all).
    await sql(db, "UPDATE jobs SET run_at = clock_timestamp() + interval '1 hour'")
    workers = [spawn_worker(WORKER_CONCURRENCY="1"), spawn_worker(WORKER_CONCURRENCY="1")]

    async def both_started() -> bool:
        return all(worker_id(w) for w in workers)

    await until(both_started, 30, "both worker processes to start")
    await sql(db, "UPDATE jobs SET run_at = clock_timestamp()")

    async def riders_respond() -> bool:
        for i, r in enumerate(riders):
            listed = await c.get(f"/api/riders/{r['id']}/offers", headers=auth(r["token"]))
            for o in listed.json()["offers"]:
                action = "reject" if i == 0 else "accept"
                await c.post(
                    f"/api/riders/{r['id']}/offers/{o['offer_id']}/{action}", headers=auth(r["token"])
                )
        assigned = "SELECT count(*) FROM orders WHERE rider_id IS NOT NULL"
        return await scalar(db, assigned) == len(orders)

    await until(riders_respond, 60, "every order to be assigned")

    for order_id in orders[:4]:  # four are delivered by their riders
        owner = await scalar(db, "SELECT rider_id::text FROM orders WHERE id = :id", id=order_id)
        token = next(r["token"] for r in riders if r["id"] == owner)
        for status in ("PICKED_UP", "DELIVERED"):
            r = await c.post(f"/api/orders/{order_id}/status", json={"status": status}, headers=auth(token))
            assert r.status_code == 200, r.text
    for order_id in orders[4:6]:  # two are cancelled by an admin after assignment
        r = await c.post(f"/api/orders/{order_id}/status", json={"status": "CANCELLED"}, headers=auth(ADMIN))
        assert r.status_code == 200, r.text

    for w in workers:  # graceful stop: finish the current batch, then exit 0
        w.send_signal(signal.SIGTERM)
        assert w.wait(timeout=15) == 0

    async with db.connect() as conn:
        rows = await conn.execute(
            text("SELECT locked_by, count(*) FROM jobs WHERE kind = 'dispatch_order' GROUP BY locked_by")
        )
        per_worker = dict(rows.tuples().all())
    assert set(per_worker) == {worker_id(w) for w in workers}, per_worker  # both processes dispatched

    report = await run_audit(db)
    assert report["ok"], {n: v for n, v in report["checks"].items() if v["violations"]}
    assert report["jobs"].get("dead", 0) == 0
    assert (
        await scalar(
            db,
            "SELECT count(*) FROM dispatch_offers WHERE rider_id = :r AND status = 'ACCEPTED'",
            r=riders[0]["id"],
        )
        == 0
    )
    assert await scalar(db, "SELECT count(*) FROM dispatch_offers WHERE status = 'REJECTED'") >= 1
    assert await scalar(db, "SELECT count(*) FROM dispatch_offers WHERE status = 'ACCEPTED'") == len(orders)
    loads = await scalar(db, "SELECT sum(active_load) FROM riders")
    assert loads == 2  # 8 assigned - 4 delivered - 2 cancelled = 2 still being carried
