"""Durable Postgres job queue (CLAUDE.md section 5, ADR-0002).

Life of a job:
    enqueue  -> queued   (in the SAME transaction as the state change that needs it)
    claim    -> running  (its own short transaction; commits before any domain work)
    complete -> done     (fenced by lease_token, in the SAME transaction as the job's effects)
    reschedule -> queued (fenced; a normal wait, e.g. "offer not expired yet"; does not use an attempt)
    fail     -> queued with backoff, or dead when the failure budget is used up

A worker that crashes leaves its job 'running' with an old lease. Once lease_expires_at passes, any worker
may claim it again; that costs one attempt. The crashed worker's token no longer matches, so even if it
wakes up it cannot complete the job (fencing).
"""

import json
import uuid
from dataclasses import dataclass
from typing import Any

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

log = structlog.get_logger(__name__)

DEFAULT_LEASE_SECONDS = 30.0
MAX_BACKOFF_SECONDS = 60.0


class LeaseLost(Exception):  # noqa: N818 - domain name reads better than LeaseLostError
    """Our lease token no longer matches: another worker reclaimed the job. Roll back and move on."""


@dataclass(frozen=True)
class ClaimedJob:
    id: int
    kind: str
    payload: dict[str, Any]
    lease_token: uuid.UUID
    attempts: int
    max_attempts: int
    reschedules: int


async def enqueue(
    conn: AsyncConnection,
    kind: str,
    payload: dict[str, Any] | None = None,
    *,
    delay_seconds: float = 0.0,
    dedupe_key: str | None = None,
    singleton_key: str | None = None,
    max_attempts: int = 5,
) -> int | None:
    """Insert a job inside the caller's transaction. Returns the id, or None if a duplicate already exists.

    ON CONFLICT DO NOTHING (no target) covers both unique indexes, so a duplicate READY event or a second
    sweeper for the same time bucket is silently absorbed instead of raising.
    """
    return (
        await conn.execute(
            text(
                "INSERT INTO jobs (kind, payload, run_at, dedupe_key, singleton_key, max_attempts) "
                "VALUES (:kind, CAST(:payload AS jsonb), clock_timestamp() + make_interval(secs => :delay), "
                ":dedupe, :singleton, :max_attempts) "
                "ON CONFLICT DO NOTHING RETURNING id"
            ),
            {
                "kind": kind,
                "payload": json.dumps(payload or {}, default=str),
                "delay": delay_seconds,
                "dedupe": dedupe_key,
                "singleton": singleton_key,
                "max_attempts": max_attempts,
            },
        )
    ).scalar_one_or_none()


async def enqueue_periodic(
    conn: AsyncConnection, kind: str, every_seconds: int, *, max_attempts: int = 3
) -> int | None:
    """Enqueue one run of a periodic job for the current time bucket (database clock, not the worker's).

    singleton_key = "<kind>:<bucket>". Every worker may try; the unique index lets exactly one row in per
    bucket, so N workers never run the same sweep N times.
    """
    return (
        await conn.execute(
            text(
                "INSERT INTO jobs (kind, singleton_key, max_attempts) VALUES (CAST(:kind AS text), "
                "CAST(:kind AS text) || ':' || "
                "CAST(floor(extract(epoch FROM clock_timestamp()) / :every) AS bigint)::text, :max_attempts) "
                "ON CONFLICT DO NOTHING RETURNING id"
            ),
            {"kind": kind, "every": every_seconds, "max_attempts": max_attempts},
        )
    ).scalar_one_or_none()


# Postgres has no UPDATE ... ORDER BY ... LIMIT, so we pick and lock the rows in a CTE first.
# SKIP LOCKED: two workers claiming at the same moment get DIFFERENT jobs instead of waiting for each other.
_CLAIM_SQL = text(
    """
    WITH c AS (
        SELECT id, status AS old_status
        FROM jobs
        WHERE (status = 'queued' AND run_at <= clock_timestamp())
           OR (status = 'running' AND lease_expires_at <= clock_timestamp())
        ORDER BY run_at, id
        LIMIT :limit
        FOR UPDATE SKIP LOCKED
    )
    UPDATE jobs AS j SET
        -- Reclaiming an expired lease means the previous run crashed or hung: that costs one attempt.
        attempts = j.attempts + CASE WHEN c.old_status = 'running' THEN 1 ELSE 0 END,
        status = CASE
            WHEN c.old_status = 'running' AND j.attempts + 1 >= j.max_attempts THEN 'dead'
            ELSE 'running' END,
        lease_token = CASE
            WHEN c.old_status = 'running' AND j.attempts + 1 >= j.max_attempts THEN NULL
            ELSE gen_random_uuid() END,
        lease_expires_at = CASE
            WHEN c.old_status = 'running' AND j.attempts + 1 >= j.max_attempts THEN NULL
            ELSE clock_timestamp() + make_interval(secs => :lease) END,
        last_error = CASE WHEN c.old_status = 'running' THEN 'lease expired' ELSE j.last_error END,
        finished_at = CASE
            WHEN c.old_status = 'running' AND j.attempts + 1 >= j.max_attempts THEN clock_timestamp()
            ELSE NULL END,
        locked_by = :worker,
        updated_at = clock_timestamp()
    FROM c
    WHERE j.id = c.id
    RETURNING j.id, j.kind, j.payload, j.status, j.lease_token, j.attempts, j.max_attempts, j.reschedules
    """
)


async def claim(
    engine: AsyncEngine, worker_id: str, *, limit: int = 10, lease_seconds: float = DEFAULT_LEASE_SECONDS
) -> list[ClaimedJob]:
    """Claim up to `limit` due jobs in a short transaction of its own, committed before any domain work.

    Committing here releases the job-row locks, so processing can lock orders first (CLAUDE.md lock order:
    orders -> offers -> rider -> jobs) without ever holding a job lock while waiting for an order lock.
    """
    async with engine.begin() as conn:
        rows = (
            await conn.execute(_CLAIM_SQL, {"limit": limit, "lease": lease_seconds, "worker": worker_id})
        ).mappings()
        claimed: list[ClaimedJob] = []
        for r in rows:
            if r["status"] == "dead":
                log.error(
                    "job_dead", job_id=r["id"], kind=r["kind"], reason="lease expired", attempts=r["attempts"]
                )
                continue
            claimed.append(
                ClaimedJob(
                    id=r["id"],
                    kind=r["kind"],
                    payload=r["payload"],
                    lease_token=r["lease_token"],
                    attempts=r["attempts"],
                    max_attempts=r["max_attempts"],
                    reschedules=r["reschedules"],
                )
            )
    return sorted(claimed, key=lambda j: j.id)


async def complete(conn: AsyncConnection, job: ClaimedJob) -> None:
    """Mark the job done INSIDE the transaction that applied its effects; the job row is the last lock taken.

    If the lease was reclaimed, raise LeaseLost so the caller's transaction (and its effects) rolls back.
    """
    result = await conn.execute(
        text(
            "UPDATE jobs SET status = 'done', lease_token = NULL, lease_expires_at = NULL, "
            "finished_at = clock_timestamp(), updated_at = clock_timestamp() "
            "WHERE id = :id AND status = 'running' AND lease_token = :token"
        ),
        {"id": job.id, "token": job.lease_token},
    )
    if result.rowcount != 1:
        raise LeaseLost(f"job {job.id}")


async def reschedule(conn: AsyncConnection, job: ClaimedJob, delay_seconds: float) -> None:
    """A normal wait (not a failure): put the job back with a later run_at. Fenced like complete()."""
    result = await conn.execute(
        text(
            "UPDATE jobs SET status = 'queued', lease_token = NULL, lease_expires_at = NULL, "
            "run_at = clock_timestamp() + make_interval(secs => :delay), reschedules = reschedules + 1, "
            "updated_at = clock_timestamp() "
            "WHERE id = :id AND status = 'running' AND lease_token = :token"
        ),
        {"id": job.id, "token": job.lease_token, "delay": max(delay_seconds, 0.0)},
    )
    if result.rowcount != 1:
        raise LeaseLost(f"job {job.id}")


async def fail(engine: AsyncEngine, job: ClaimedJob, error: str) -> str | None:
    """Record a failed run in its own transaction (the handler's transaction has already rolled back).

    Exponential backoff (1, 2, 4 ... capped at 60 s) or 'dead' once attempts reach max_attempts.
    Returns the new status, or None if we had already lost the lease (nothing to record).
    """
    async with engine.begin() as conn:
        return (
            await conn.execute(
                text(
                    """
                    UPDATE jobs SET
                        attempts = attempts + 1,
                        status = CASE WHEN attempts + 1 >= max_attempts THEN 'dead' ELSE 'queued' END,
                        run_at = clock_timestamp()
                                 + make_interval(secs => LEAST(power(2, attempts), :cap)),
                        finished_at = CASE WHEN attempts + 1 >= max_attempts THEN clock_timestamp() END,
                        lease_token = NULL, lease_expires_at = NULL,
                        last_error = left(:error, 500), updated_at = clock_timestamp()
                    WHERE id = :id AND status = 'running' AND lease_token = :token
                    RETURNING status
                    """
                ),
                {"id": job.id, "token": job.lease_token, "error": error, "cap": MAX_BACKOFF_SECONDS},
            )
        ).scalar_one_or_none()
