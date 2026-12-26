"""Wake-ups for the open tracking streams of one API process: a Postgres LISTEN plus ONE shared safety poll.

A wake-up means "this order may have new events". Streams then read the events themselves from Postgres, so a
lost, duplicated or late wake-up can only delay an update, never lose or invent one. Streams never poll on
their own: they wait for a wake-up, a heartbeat or their deadline (app/tracking/stream.py).

Two sources of wake-ups:
1. LISTEN (primary). Its own asyncpg connection, never a pooled one. If it drops, the hub reconnects with
   backoff and wakes every stream once it is back, because notifications sent while it was away are gone.
2. The shared safety poll (fallback, runs even while LISTEN is healthy). Every `poll_seconds`, ONE query reads
   `orders.event_seq` for every tracked order (`WHERE id = ANY(...)`, in chunks) and wakes only the streams
   whose cursor is behind. Cost: one query per interval per process, whatever the number of streams.
   The query borrows a pooled connection and returns it at once; nothing is held between polls.
   The same query also reads the assigned rider's `position_at` (LEFT JOIN riders): a stream that sends
   rider locations is woken when its rider has a NEWER stored position than the one it last considered.
   Rider pings themselves send no NOTIFY (a ping every 5 s per rider would flood the listener); a new
   position reaches a customer within one poll interval instead (ADR-0016).
"""

import asyncio
import contextlib
import signal
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from types import FrameType
from typing import Any

import asyncpg
import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.core.events import ORDER_EVENTS_CHANNEL

log = structlog.get_logger(__name__)

LISTENER_APP_NAME = "tomato-tracking-listener"
POLL_CHUNK = 1000  # order ids per poll query
_PING_SECONDS = 15.0
_MAX_BACKOFF_SECONDS = 5.0


def asyncpg_dsn(database_url: str) -> str:
    """SQLAlchemy's postgresql+asyncpg:// URL as a plain DSN asyncpg understands."""
    return database_url.replace("postgresql+asyncpg://", "postgresql://", 1)


@dataclass(eq=False)
class Subscription:
    """One open stream's interest in one order. The stream keeps `after` = the last seq it has sent."""

    after: int
    wake: asyncio.Event = field(default_factory=asyncio.Event)
    location: bool = False  # the stream sends rider locations: wake it for newer rider positions too
    position_seen: datetime | None = None  # newest rider position_at the stream has considered


class TrackingHub:
    def __init__(
        self,
        dsn: str,
        engine: AsyncEngine,
        *,
        listen: bool = True,
        poll_seconds: float = 5.0,
        max_streams: int = 500,
    ) -> None:
        self._dsn = dsn
        self._engine = engine
        self._listen = listen
        self.poll_seconds = poll_seconds
        self.max_streams = max_streams
        self.active_streams = 0
        self.closing = asyncio.Event()  # set on shutdown: every stream ends promptly
        self.listener_ready = asyncio.Event()  # set while the LISTEN connection is up
        self.polls = 0  # completed shared polls (observability and tests)
        self._subscribers: dict[str, set[Subscription]] = {}
        self._listen_task: asyncio.Task[None] | None = None
        self._poll_task: asyncio.Task[None] | None = None
        self._restore_signals: dict[int, Any] = {}

    # ---------- lifecycle ----------

    async def start(self) -> None:
        if self._listen:
            self._listen_task = asyncio.create_task(self._run_listener(), name="tracking-listener")
        self._poll_task = asyncio.create_task(self._run_poller(), name="tracking-poller")
        self._chain_exit_signals()

    def begin_shutdown(self) -> None:
        self.closing.set()
        self._wake_all()  # streams waiting for a wake-up notice `closing` at once

    async def stop(self) -> None:
        self.begin_shutdown()
        self._unchain_exit_signals()
        for task in (self._listen_task, self._poll_task):
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        self._listen_task = self._poll_task = None

    def _chain_exit_signals(self) -> None:
        """End streams as soon as the server is asked to stop.

        uvicorn waits for open responses before it runs the lifespan shutdown, and an SSE response never
        finishes by itself, so without this a SIGTERM would hang until the platform kills the process. We
        wrap whatever SIGTERM/SIGINT handler is installed (uvicorn's) and restore it on stop.
        """
        try:
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGINT):
                previous = signal.getsignal(sig)

                def handler(signum: int, frame: FrameType | None, previous: Any = previous) -> None:
                    loop.call_soon_threadsafe(self.begin_shutdown)
                    if callable(previous):
                        previous(signum, frame)

                signal.signal(sig, handler)
                self._restore_signals[sig] = previous
        except ValueError:  # not the main thread: signals are not ours to handle
            self._restore_signals.clear()

    def _unchain_exit_signals(self) -> None:
        for sig, previous in self._restore_signals.items():
            with contextlib.suppress(ValueError, TypeError):
                signal.signal(sig, previous)
        self._restore_signals.clear()

    # ---------- streams ----------

    def try_acquire_stream(self) -> bool:
        if self.active_streams >= self.max_streams:
            return False
        self.active_streams += 1
        return True

    def release_stream(self) -> None:
        self.active_streams -= 1

    @contextlib.contextmanager
    def subscribe(self, order_id: str, after: int = 0, *, location: bool = False) -> Iterator[Subscription]:
        """Register interest in an order; the subscription's `wake` is set when it may have new events
        (or, with `location`, when the order's rider has a newer stored position)."""
        sub = Subscription(after=after, location=location)
        self._subscribers.setdefault(order_id, set()).add(sub)
        try:
            yield sub
        finally:
            subs = self._subscribers.get(order_id)
            if subs is not None:
                subs.discard(sub)
                if not subs:
                    del self._subscribers[order_id]

    def tracked_orders(self) -> list[str]:
        return list(self._subscribers)

    def _wake(self, order_id: str) -> None:
        for sub in self._subscribers.get(order_id, ()):
            sub.wake.set()

    def _wake_all(self) -> None:
        for subs in self._subscribers.values():
            for sub in subs:
                sub.wake.set()

    # ---------- the shared safety poll ----------

    async def poll_once(self) -> int:
        """One batched read of event_seq (and the assigned rider's position_at) for every tracked order;
        wakes only streams that are behind, or that send locations and have not seen the newest position.

        Returns the number of subscriptions woken. Safe to call at any time (the loop below calls it).
        """
        order_ids = self.tracked_orders()
        heads: dict[str, tuple[int, datetime | None]] = {}
        for i in range(0, len(order_ids), POLL_CHUNK):
            chunk = [uuid.UUID(o) for o in order_ids[i : i + POLL_CHUNK]]
            async with self._engine.connect() as conn:  # returned to the pool before anyone is woken
                rows = await conn.execute(
                    text(
                        "SELECT o.id, o.event_seq, r.position_at FROM orders o "
                        "LEFT JOIN riders r ON r.id = o.rider_id WHERE o.id = ANY(:ids)"
                    ),
                    {"ids": chunk},
                )
                heads.update({str(r.id): (r.event_seq, r.position_at) for r in rows})
        woken = 0
        for order_id, (head, position_at) in heads.items():
            for sub in self._subscribers.get(order_id, ()):
                newer_position = (
                    sub.location
                    and position_at is not None
                    and (sub.position_seen is None or position_at > sub.position_seen)
                )
                if sub.after < head or newer_position:
                    sub.wake.set()
                    woken += 1
        self.polls += 1
        return woken

    async def _run_poller(self) -> None:
        while not self.closing.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.closing.wait(), self.poll_seconds)
            if self.closing.is_set():
                return
            if not self._subscribers:
                continue  # nothing tracked: no query at all
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # the database may be briefly unavailable; try again next interval
                log.warning("tracking_poll_failed", error=str(exc))

    # ---------- the listener ----------

    def _on_notify(self, _conn: object, _pid: int, _channel: str, payload: str) -> None:
        self._wake(payload)

    async def _run_listener(self) -> None:
        backoff = 0.5
        while not self.closing.is_set():
            conn: asyncpg.Connection | None = None
            try:
                conn = await asyncpg.connect(
                    self._dsn, timeout=5, server_settings={"application_name": LISTENER_APP_NAME}
                )
                lost = asyncio.Event()
                conn.add_termination_listener(lambda _c, lost=lost: lost.set())
                await conn.add_listener(ORDER_EVENTS_CHANNEL, self._on_notify)
                self.listener_ready.set()
                self._wake_all()  # anything sent while we were not listening is gone: re-read everything
                log.info("tracking_listener_up")
                backoff = 0.5
                while not lost.is_set():
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(lost.wait(), _PING_SECONDS)
                    if not lost.is_set():
                        await conn.fetchval("SELECT 1", timeout=5)  # notice a silently dead connection
                raise ConnectionError("listener connection terminated")
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # any failure: the shared poll keeps streams correct while we retry
                self.listener_ready.clear()
                log.warning("tracking_listener_down", error=str(exc), retry_in_s=backoff)
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self.closing.wait(), backoff)
                backoff = min(backoff * 2, _MAX_BACKOFF_SECONDS)
            finally:
                self.listener_ready.clear()
                if conn is not None and not conn.is_closed():
                    with contextlib.suppress(Exception):
                        await asyncio.wait_for(conn.close(), 2)
