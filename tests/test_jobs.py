"""Durable job queue on REAL Postgres: dedupe, claiming, SKIP LOCKED, fencing, crash recovery, retries."""

import asyncio
import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.jobs.queue import LeaseLost, claim, complete, enqueue, fail, reschedule


async def add(db: AsyncEngine, kind: str = "test", **kwargs: object) -> int | None:
    async with db.begin() as conn:
        return await enqueue(conn, kind, {"n": 1}, **kwargs)  # type: ignore[arg-type]


async def job_row(db: AsyncEngine, job_id: int) -> dict:
    async with db.connect() as conn:
        row = (await conn.execute(text("SELECT * FROM jobs WHERE id = :id"), {"id": job_id})).mappings().one()
        return dict(row)


async def expire_lease(db: AsyncEngine, job_id: int) -> None:
    """Simulate a crashed worker: its lease ran out without the job being completed."""
    async with db.begin() as conn:
        await conn.execute(
            text("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = :id"),
            {"id": job_id},
        )


# ---------- enqueue and duplicate prevention ----------


async def test_enqueue_returns_id_and_job_is_queued(db):
    job_id = await add(db)
    row = await job_row(db, job_id)
    assert row["status"] == "queued" and row["attempts"] == 0 and row["payload"] == {"n": 1}
    assert row["lease_token"] is None


async def test_duplicate_dedupe_key_is_absorbed_while_live(db):
    first = await add(db, dedupe_key="dispatch:o1")
    assert first is not None
    assert await add(db, dedupe_key="dispatch:o1") is None  # duplicate READY event: no second job
    [job] = await claim(db, "w1")
    assert await add(db, dedupe_key="dispatch:o1") is None  # still live while running


async def test_dedupe_key_can_be_reused_after_the_job_finishes(db):
    await add(db, dedupe_key="dispatch:o1")
    [job] = await claim(db, "w1")
    async with db.begin() as conn:
        await complete(conn, job)
    assert await add(db, dedupe_key="dispatch:o1") is not None  # e.g. re-dispatch later is allowed


async def test_singleton_key_is_unique_forever(db):
    assert await add(db, singleton_key="sweep:100") is not None
    [job] = await claim(db, "w1")
    async with db.begin() as conn:
        await complete(conn, job)
    assert await add(db, singleton_key="sweep:100") is None  # same time bucket never runs twice
    assert await add(db, singleton_key="sweep:101") is not None


# ---------- claiming ----------


async def test_future_jobs_are_not_claimed(db):
    await add(db, delay_seconds=60)
    assert await claim(db, "w1") == []


async def test_claim_order_is_run_at_then_id_and_respects_limit(db):
    later = await add(db, delay_seconds=0.0)
    async with db.begin() as conn:  # make this one older so it must come first
        earlier = await enqueue(conn, "test", delay_seconds=-10)
    third = await add(db)
    jobs = await claim(db, "w1", limit=2)
    assert {j.id for j in jobs} == {earlier, later}
    [rest] = await claim(db, "w1")
    assert rest.id == third


async def test_claim_sets_lease_and_owner(db):
    job_id = await add(db)
    [job] = await claim(db, "worker-a", lease_seconds=30)
    row = await job_row(db, job_id)
    assert row["status"] == "running" and row["locked_by"] == "worker-a"
    assert row["lease_token"] == job.lease_token and row["lease_expires_at"] is not None
    assert row["attempts"] == 0  # a normal claim does not use the failure budget


async def test_concurrent_claimers_never_get_the_same_job(db):
    ids = {await add(db) for _ in range(30)}
    results = await asyncio.gather(*(claim(db, f"w{i}", limit=4) for i in range(10)))
    claimed = [j.id for batch in results for j in batch]
    assert len(claimed) == len(set(claimed)) == 30  # every job exactly once
    assert set(claimed) == ids


async def test_running_job_with_live_lease_is_not_claimed_again(db):
    await add(db)
    assert len(await claim(db, "w1")) == 1
    assert await claim(db, "w2") == []


# ---------- fencing and crash recovery ----------


async def test_complete_with_current_token(db):
    job_id = await add(db)
    [job] = await claim(db, "w1")
    async with db.begin() as conn:
        await complete(conn, job)
    row = await job_row(db, job_id)
    assert row["status"] == "done" and row["lease_token"] is None and row["finished_at"] is not None


async def test_expired_lease_is_reclaimed_and_costs_one_attempt(db):
    job_id = await add(db)
    [crashed] = await claim(db, "w1")
    await expire_lease(db, job_id)
    [recovered] = await claim(db, "w2")
    assert recovered.id == job_id and recovered.lease_token != crashed.lease_token
    row = await job_row(db, job_id)
    assert row["attempts"] == 1 and row["locked_by"] == "w2" and row["last_error"] == "lease expired"


async def test_stale_worker_cannot_complete_after_reclaim(db):
    job_id = await add(db)
    [crashed] = await claim(db, "w1")
    await expire_lease(db, job_id)
    [recovered] = await claim(db, "w2")
    async with db.begin() as conn:
        with pytest.raises(LeaseLost):
            await complete(conn, crashed)  # the old worker woke up: its token is fenced off
    async with db.begin() as conn:
        await complete(conn, recovered)
    assert (await job_row(db, job_id))["status"] == "done"


async def test_lost_lease_rolls_back_the_jobs_effects(db):
    """Effects and completion share one transaction, so a fenced-off worker leaves no trace."""
    job_id = await add(db)
    [crashed] = await claim(db, "w1")
    await expire_lease(db, job_id)
    await claim(db, "w2")
    marker = f"effect-{uuid.uuid4()}"
    with pytest.raises(LeaseLost):
        async with db.begin() as conn:
            await conn.execute(
                text("INSERT INTO users (role, name) VALUES ('customer', :n)"), {"n": marker}
            )  # the job's "effect"
            await complete(conn, crashed)
    async with db.connect() as conn:
        found = (await conn.execute(text("SELECT 1 FROM users WHERE name = :n"), {"n": marker})).first()
    assert found is None


async def test_expired_lease_on_last_attempt_goes_dead(db):
    job_id = await add(db, max_attempts=2)
    for _ in range(2):
        await claim(db, "w")
        await expire_lease(db, job_id)
    assert await claim(db, "w") == []  # second expiry used the budget: dead, not handed out
    row = await job_row(db, job_id)
    assert row["status"] == "dead" and row["attempts"] == 2 and row["lease_token"] is None


async def test_dead_job_frees_its_dedupe_key(db):
    job_id = await add(db, dedupe_key="dispatch:o9", max_attempts=1)
    await claim(db, "w")
    await expire_lease(db, job_id)
    await claim(db, "w")
    assert (await job_row(db, job_id))["status"] == "dead"
    assert await add(db, dedupe_key="dispatch:o9") is not None


# ---------- failures and normal waits ----------


async def test_fail_requeues_with_backoff(db):
    job_id = await add(db)
    [job] = await claim(db, "w1")
    assert await fail(db, job, "boom") == "queued"
    row = await job_row(db, job_id)
    assert row["attempts"] == 1 and row["last_error"] == "boom" and row["lease_token"] is None
    assert await claim(db, "w1") == []  # backoff: not due yet
    async with db.connect() as conn:
        delay = (
            await conn.execute(
                text("SELECT extract(epoch FROM run_at - updated_at) FROM jobs WHERE id = :id"),
                {"id": job_id},
            )
        ).scalar_one()
    assert 0.9 < float(delay) < 1.5  # 2^0 = 1 second


async def test_fail_at_max_attempts_goes_dead(db):
    job_id = await add(db, max_attempts=1)
    [job] = await claim(db, "w1")
    assert await fail(db, job, "boom") == "dead"
    row = await job_row(db, job_id)
    assert row["status"] == "dead" and row["finished_at"] is not None


async def test_fail_with_lost_lease_records_nothing(db):
    job_id = await add(db)
    [crashed] = await claim(db, "w1")
    await expire_lease(db, job_id)
    await claim(db, "w2")
    assert await fail(db, crashed, "late") is None
    assert (await job_row(db, job_id))["status"] == "running"


async def test_reschedule_is_a_wait_not_a_failure(db):
    job_id = await add(db)
    [job] = await claim(db, "w1")
    async with db.begin() as conn:
        await reschedule(conn, job, 0)
    row = await job_row(db, job_id)
    assert row["status"] == "queued" and row["reschedules"] == 1 and row["attempts"] == 0
    [again] = await claim(db, "w1")
    assert again.id == job_id and again.reschedules == 1


async def test_reschedule_is_fenced(db):
    job_id = await add(db)
    [crashed] = await claim(db, "w1")
    await expire_lease(db, job_id)
    await claim(db, "w2")
    async with db.begin() as conn:
        with pytest.raises(LeaseLost):
            await reschedule(conn, crashed, 5)


async def test_database_refuses_running_job_without_lease(db):
    job_id = await add(db)
    with pytest.raises(Exception, match="jobs_lease_ck"):
        async with db.begin() as conn:
            await conn.execute(text("UPDATE jobs SET status = 'running' WHERE id = :id"), {"id": job_id})
