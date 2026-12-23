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
