"""Background worker: claims due jobs and runs their handlers. Run with `make worker` (python -m app.jobs).

Every job run is two transactions (CLAUDE.md section 5):
    1. claim()   - short transaction, commits, releases the job-row lock
    2. handler   - locks domain rows in the global order (orders -> offers -> rider), does the work, and
                   finally completes or reschedules the job (jobs are the LAST lock), all in ONE transaction

Recovery needs no special code: on start-up the first claim() picks up overdue jobs and jobs whose lease
expired because a previous worker crashed. Any number of workers can run side by side (SKIP LOCKED).
"""

import asyncio
import contextlib
import os
import signal
import socket
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import structlog
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.core.config import Settings, get_settings
from app.core.db import create_engine
from app.core.logging import configure_logging
from app.core.redis import create_redis
from app.jobs.queue import ClaimedJob, LeaseLost, claim, complete, enqueue_periodic, fail, reschedule

log = structlog.get_logger(__name__)


@dataclass(frozen=True)
class JobContext:
    """What a handler may use. Handlers get their database connection from the worker, never their own."""

    engine: AsyncEngine
    redis: Redis
    settings: Settings


# A handler does the job's work inside the worker's transaction.
# Return None -> the job is done.  Return a number -> "not yet": run again after that many seconds.
Handler = Callable[[JobContext, AsyncConnection, ClaimedJob], Awaitable[float | None]]

HANDLERS: dict[str, Handler] = {}


def handler(kind: str) -> Callable[[Handler], Handler]:
    """Register a handler for a job kind: @handler("dispatch_order")."""

    def register(fn: Handler) -> Handler:
        if kind in HANDLERS:
            raise ValueError(f"duplicate handler for job kind {kind!r}")
        HANDLERS[kind] = fn
        return fn

    return register


@handler("noop")
async def noop(ctx: JobContext, conn: AsyncConnection, job: ClaimedJob) -> float | None:
    """Does nothing. Lets you watch a job travel through the queue by hand."""
    return None


def default_worker_id() -> str:
    return f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"


class Worker:
    def __init__(
        self,
        ctx: JobContext,
        handlers: dict[str, Handler] | None = None,
        *,
        worker_id: str | None = None,
        concurrency: int = 4,
        poll_seconds: float = 0.5,
        lease_seconds: float = 30.0,
        periodic: dict[str, int] | None = None,
    ) -> None:
        self.ctx = ctx
        self.handlers = HANDLERS if handlers is None else handlers
        self.worker_id = worker_id or default_worker_id()
        self.concurrency = concurrency
        self.poll_seconds = poll_seconds
        self.lease_seconds = lease_seconds
        self.periodic = periodic or {}  # job kind -> run every N seconds
        self._last_bucket: dict[str, int] = {}

    async def schedule_periodic(self) -> int:
        """Enqueue periodic jobs whose time bucket has changed. Returns how many this worker inserted.

        The local clock only decides how often we TRY (once per bucket); the database clock decides the
        bucket in the key, so workers with slightly different clocks still agree on one job per bucket.
        """
        inserted = 0
        for kind, every in self.periodic.items():
            bucket = int(time.time() // every)
            if self._last_bucket.get(kind) == bucket:
                continue
            async with self.ctx.engine.begin() as conn:
                if await enqueue_periodic(conn, kind, every) is not None:
                    inserted += 1
            self._last_bucket[kind] = bucket
        return inserted

    async def run_once(self) -> int:
        """Claim up to `concurrency` due jobs and run them side by side. Returns how many were claimed."""
        jobs = await claim(
            self.ctx.engine, self.worker_id, limit=self.concurrency, lease_seconds=self.lease_seconds
        )
        if jobs:
            await asyncio.gather(*(self.process(job) for job in jobs))
        return len(jobs)

    async def process(self, job: ClaimedJob) -> None:
        bound = log.bind(job_id=job.id, kind=job.kind, attempts=job.attempts)
        try:
            fn = self.handlers.get(job.kind)
            if fn is None:
                raise LookupError(f"no handler for job kind {job.kind!r}")
            async with self.ctx.engine.begin() as conn:
                delay = await fn(self.ctx, conn, job)
                if delay is None:
                    await complete(conn, job)
                else:
                    await reschedule(conn, job, delay)
            bound.debug("job_done" if delay is None else "job_rescheduled", delay=delay)
        except LeaseLost:
            # Another worker owns the job now; our transaction (and its effects) rolled back. Not an error.
            bound.warning("job_lease_lost")
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - one bad job must never stop the worker
            status = await self._record_failure(job, exc)
            bound.error("job_failed", error=type(exc).__name__, detail=str(exc)[:200], new_status=status)

    async def _record_failure(self, job: ClaimedJob, exc: Exception) -> str | None:
        try:
            return await fail(self.ctx.engine, job, f"{type(exc).__name__}: {exc}")
        except Exception:  # noqa: BLE001 - e.g. database down; the lease will expire and the job is retried
            log.exception("job_fail_record_failed", job_id=job.id)
            return None

    async def run(self, stop: asyncio.Event) -> None:
        """Loop until `stop` is set. A full batch means more work may be waiting, so don't sleep."""
        log.info("worker_started", worker_id=self.worker_id, kinds=sorted(self.handlers))
        while not stop.is_set():
            try:
                await self.schedule_periodic()
                claimed = await self.run_once()
            except Exception:  # noqa: BLE001 - database briefly unreachable: back off, keep running
                log.exception("worker_loop_error")
                claimed = 0
            if claimed < self.concurrency:
                with contextlib.suppress(TimeoutError):  # nothing due: sleep, but wake at once on stop
                    await asyncio.wait_for(stop.wait(), timeout=self.poll_seconds)
        log.info("worker_stopped", worker_id=self.worker_id)


def load_handlers() -> None:
    """Import every module that registers handlers (imported here, not at the top, to avoid import cycles)."""
    import app.dispatch.jobs  # noqa: F401, PLC0415
    import app.riders.jobs  # noqa: F401, PLC0415


async def amain() -> None:
    settings = get_settings()
    load_handlers()
    configure_logging(settings.log_level)
    engine = create_engine(settings)
    redis = create_redis(settings)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)  # finish the current batch, then exit cleanly
    worker = Worker(
        JobContext(engine=engine, redis=redis, settings=settings),
        concurrency=settings.worker_concurrency,
        poll_seconds=settings.worker_poll_seconds,
        lease_seconds=settings.job_lease_seconds,
        periodic={"presence_sweep": settings.presence_sweep_seconds},
    )
    try:
        await worker.run(stop)
    finally:
        await redis.aclose()
        await engine.dispose()
