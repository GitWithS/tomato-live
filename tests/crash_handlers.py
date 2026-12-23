"""A job kind used only by the crash tests. Imported by the test worker processes, never by the app."""

import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from app.jobs.queue import ClaimedJob
from app.jobs.worker import JobContext, handler


@handler("crash_probe")
async def crash_probe(ctx: JobContext, conn: AsyncConnection, job: ClaimedJob) -> float | None:
    """Writes a visible effect, then on its FIRST run hangs until the process is killed."""
    await conn.execute(
        text("INSERT INTO users (role, name) VALUES ('customer', :n)"), {"n": job.payload["name"]}
    )
    if job.attempts == 0:
        await asyncio.sleep(120)  # the test kills the process with SIGKILL during this sleep
    return None


@handler("barrier_probe")
async def barrier_probe(ctx: JobContext, conn: AsyncConnection, job: ClaimedJob) -> float | None:
    """Holds its job until `parties` barrier jobs are being held AT THE SAME TIME (a barrier in Redis).

    No sleeping and no timing assumptions: each holder announces itself (INCR) and then blocks on BLPOP.
    The LAST holder to arrive pushes one release token per party, which wakes everyone at once. With each
    worker allowed one job at a time, a worker holding job A cannot also claim job B, so the barrier can
    only open if a DIFFERENT worker is holding job B at that moment. `max_wait_s` only bounds a failure.
    """
    key, parties = job.payload["barrier"], int(job.payload["parties"])
    arrived = await ctx.redis.incr(f"{key}:arrived")
    if arrived == parties:
        await ctx.redis.rpush(f"{key}:go", *(["go"] * parties))
    for _ in range(int(job.payload.get("max_wait_s", 10))):
        # 1 s per BLPOP keeps us under the client's 2 s socket timeout; it returns as soon as a token exists.
        if await ctx.redis.blpop([f"{key}:go"], timeout=1) is not None:
            return None
    raise TimeoutError(f"barrier {key}: only {arrived} of {parties} jobs were held at the same time")
