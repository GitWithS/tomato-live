"""Dispatch background jobs. Registered with the worker when this module is imported."""

import uuid

from sqlalchemy.ext.asyncio import AsyncConnection

from app.dispatch.service import NO_RIDER_RETRY_SECONDS, dispatch_order, expire_offer
from app.jobs.queue import ClaimedJob
from app.jobs.worker import JobContext, handler

MAX_NO_RIDER_RETRY_SECONDS = 15.0


@handler("dispatch_order")
async def dispatch_order_job(ctx: JobContext, conn: AsyncConnection, job: ClaimedJob) -> float | None:
    outcome = await dispatch_order(conn, ctx.redis, uuid.UUID(job.payload["order_id"]))
    if outcome.status == "no_rider":
        # Not a failure: wait and look again (5 s, growing slowly to 15 s). Uses no retry attempts.
        return min(NO_RIDER_RETRY_SECONDS + job.reschedules, MAX_NO_RIDER_RETRY_SECONDS)
    return None


@handler("offer_timeout")
async def offer_timeout_job(ctx: JobContext, conn: AsyncConnection, job: ClaimedJob) -> float | None:
    outcome = await expire_offer(conn, uuid.UUID(job.payload["offer_id"]), uuid.UUID(job.payload["order_id"]))
    if outcome.status == "too_early":  # woke up before expires_at: wait exactly the remaining time
        return outcome.wait_seconds
    return None
