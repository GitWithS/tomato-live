"""Rider background jobs. Registered with the worker when this module is imported."""

import structlog
from sqlalchemy.ext.asyncio import AsyncConnection

from app.jobs.queue import ClaimedJob
from app.jobs.worker import JobContext, handler
from app.riders.presence import sweep_offline

log = structlog.get_logger(__name__)


@handler("presence_sweep")
async def presence_sweep(ctx: JobContext, conn: AsyncConnection, job: ClaimedJob) -> float | None:
    """Periodic: mark riders OFFLINE after 60 s without a ping."""
    swept = await sweep_offline(conn)
    if swept:
        log.info("riders_marked_offline", count=len(swept))
    return None
