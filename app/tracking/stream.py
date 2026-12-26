"""The SSE stream for one order: replay from Postgres by `seq`, then wait for wake-ups, then read again.

Rules (ADR-0011):
- Events come ONLY from order_events, read by cursor (`seq > after`); the SSE `id:` is the event's seq.
- No database connection is held between reads: each read borrows a pooled connection and returns it.
- A stream never polls on its own timer. It reads when woken: by a NOTIFY, by the hub's ONE shared safety
  poll (app/tracking/hub.py), by a listener reconnect, or by shutdown.
- The stream subscribes BEFORE its first read and clears its wake-up flag BEFORE every read, so a wake-up that
  arrives during a read is never lost (the next wait returns at once).
- The maximum stream duration is checked before every read, before every event sent and before every wait,
  so a continuous backlog cannot keep a stream open past its deadline (the client resumes by Last-Event-ID).
- Access is re-checked on every read (same rule as GET /api/orders/{id}); if the caller is no longer a party
  the stream closes without `end` and a reconnect gets 404.
- `event: end` is sent only once the order is DELIVERED/CANCELLED AND every event up to orders.event_seq has
  been sent; status, parties and head are read in the same statement (one snapshot) as the events.
- Sending is backpressured (each chunk waits for the socket); a client that stops reading for
  `tracking_send_timeout_seconds` is disconnected, so nothing piles up in memory.
- ETA frames (ADR-0014) only when the client asked for them (`?include=eta`): `event: eta` WITHOUT an `id:`,
  never stored in order_events, so the replay and Last-Event-ID are exactly as without them. Considered
  after the replay, after any read that delivered events, and at each heartbeat tick (newer rider
  positions create no events); sent only when the ETA changed materially (model.materially_changed), and
  never once the order is DELIVERED/CANCELLED. An ETA failure skips the frame, never the stream.
"""

import asyncio
import contextlib
import json
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.responses import StreamingResponse
from starlette.types import Receive, Scope, Send

from app.auth.tokens import Principal
from app.core.config import Settings
from app.eta.model import Eta, materially_changed
from app.eta.schemas import EtaOut
from app.orders.state_machine import CANCELLED, DELIVERED, OrderFacts, is_party
from app.tracking.hub import TrackingHub
from app.tracking.privacy import visible_payload

log = structlog.get_logger(__name__)

TERMINAL = (DELIVERED, CANCELLED)
RETRY_MS = 3000  # how long a browser waits before reconnecting (it then sends Last-Event-ID)
BATCH = 100  # events per read; a longer backlog is read in several batches

EtaSource = Callable[[], Awaitable[tuple[Eta, EtaOut] | None]]


@dataclass(frozen=True)
class Event:
    seq: int
    type: str
    payload: dict[str, Any]
    at: str


@dataclass(frozen=True)
class Snapshot:
    facts: OrderFacts  # status and parties, for the end rule and the access re-check
    head: int  # orders.event_seq: the newest event that exists
    events: list[Event]


async def read_snapshot(engine: AsyncEngine, order_id: uuid.UUID, after: int) -> Snapshot | None:
    """Order status and parties, newest seq and the next events after the cursor, from ONE statement."""
    async with engine.connect() as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT o.status, o.customer_id, o.restaurant_id, o.rider_id, o.payment_status, "
                    "o.event_seq, e.seq, e.type, e.payload, e.created_at "
                    "FROM orders o LEFT JOIN LATERAL ("
                    "  SELECT seq, type, payload, created_at FROM order_events "
                    "  WHERE order_id = o.id AND seq > :after AND seq <= o.event_seq "
                    "  ORDER BY seq LIMIT :limit"
                    ") e ON true WHERE o.id = :id"
                ),
                {"id": order_id, "after": after, "limit": BATCH},
            )
        ).all()
    if not rows:
        return None
    first = rows[0]
    facts = OrderFacts(
        status=first.status,
        customer_id=first.customer_id,
        restaurant_id=first.restaurant_id,
        rider_id=first.rider_id,
        payment_status=first.payment_status,
    )
    events = [
        Event(
            seq=r.seq,
            type=r.type,
            payload=json.loads(r.payload) if isinstance(r.payload, str) else r.payload,
            at=r.created_at.isoformat(),
        )
        for r in rows
        if r.seq is not None
    ]
    return Snapshot(facts=facts, head=first.event_seq, events=events)


def event_frame(order_id: uuid.UUID, event: Event, role: str) -> bytes:
    data = {
        "order_id": str(order_id),
        "seq": event.seq,
        "type": event.type,
        "at": event.at,
        "data": visible_payload(role, event.type, event.payload),
    }
    return f"id: {event.seq}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n".encode()


def end_frame(status: str) -> bytes:
    return f"event: end\ndata: {json.dumps({'status': status})}\n\n".encode()


HEARTBEAT = b": ping\n\n"


def eta_frame(out: EtaOut) -> bytes:
    return f"event: eta\ndata: {out.model_dump_json()}\n\n".encode()  # no `id:` (ADR-0014)


async def event_stream(
    engine: AsyncEngine,
    hub: TrackingHub,
    settings: Settings,
    order_id: uuid.UUID,
    principal: Principal,
    after: int,
    *,
    clock: Callable[[], float] = time.monotonic,
    eta: EtaSource | None = None,
) -> AsyncIterator[bytes]:
    yield f"retry: {RETRY_MS}\n\n".encode()
    last_eta: Eta | None = None
    eta_due = eta is not None  # the first ETA comes right after the replay

    async def next_eta_frame() -> bytes | None:
        nonlocal last_eta
        if eta is None:
            return None
        try:
            found = await eta()
        except Exception as exc:  # noqa: BLE001 - an ETA problem must never break the event stream
            log.warning("tracking_eta_failed", order_id=str(order_id), error_type=type(exc).__name__)
            return None
        if found is None or found[0].order_status in TERMINAL:
            return None
        current, out = found
        if not materially_changed(last_eta, current, settings.eta_sse_min_change_seconds):
            return None
        last_eta = current
        return eta_frame(out)

    heartbeat = settings.tracking_heartbeat_seconds
    last_sent = clock()
    deadline = last_sent + settings.tracking_max_stream_seconds

    def must_stop() -> bool:
        # Ends without `end`: the client reconnects with Last-Event-ID and nothing is lost.
        return hub.closing.is_set() or clock() >= deadline

    with hub.subscribe(str(order_id), after) as sub:  # subscribe BEFORE the first read (no lost wake-up)
        while True:
            if must_stop():  # also stops a stream that always has another batch to send
                return
            sub.wake.clear()  # clear BEFORE reading: a wake-up during the read re-sets it
            snap = await read_snapshot(engine, order_id, after)  # connection already returned to the pool
            if snap is None or not is_party(snap.facts, principal):
                return  # gone, or the caller no longer may see it: a reconnect gets 404
            for event in snap.events:
                if must_stop():
                    return
                yield event_frame(order_id, event, principal.role)
                after = sub.after = event.seq  # the shared poll compares this with orders.event_seq
                last_sent = clock()
                eta_due = eta is not None  # an event may change the ETA's inputs (assignment, pickup)
            if len(snap.events) == BATCH:
                continue  # more backlog: read on (the deadline is checked first)
            if snap.facts.status in TERMINAL and after >= snap.head:
                if must_stop():
                    return
                yield end_frame(snap.facts.status)
                return
            if eta_due:  # caught up: after the replay, or after new events
                eta_due = False
                frame = await next_eta_frame()
                if frame is not None:
                    if must_stop():
                        return
                    yield frame
                    last_sent = clock()

            while not sub.wake.is_set():  # wait for a wake-up; heartbeat meanwhile
                if must_stop():
                    return
                now = clock()
                if now - last_sent >= heartbeat:
                    frame = await next_eta_frame()  # newer rider positions create no events
                    if must_stop():
                        return
                    yield frame or HEARTBEAT  # a sent ETA frame is the heartbeat
                    last_sent = now = clock()
                timeout = min(last_sent + heartbeat, deadline) - now
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(sub.wake.wait(), max(timeout, 0.0))


class SSEResponse(StreamingResponse):
    """StreamingResponse with a per-chunk send timeout and a callback that always runs when it ends."""

    media_type = "text/event-stream"

    def __init__(
        self, content: AsyncIterator[bytes], *, send_timeout: float, on_close: Callable[[], None]
    ) -> None:
        super().__init__(
            content,
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
            media_type=self.media_type,
        )
        self._send_timeout = send_timeout
        self._on_close = on_close

    async def stream_response(self, send: Send) -> None:
        await send({"type": "http.response.start", "status": self.status_code, "headers": self.raw_headers})
        async for chunk in self.body_iterator:
            message = {"type": "http.response.body", "body": chunk, "more_body": True}
            try:
                await asyncio.wait_for(send(message), self._send_timeout)
            except TimeoutError:
                log.warning("sse_client_too_slow", send_timeout_s=self._send_timeout)
                return  # the server closes the connection; buffered data is dropped with it
        await send({"type": "http.response.body", "body": b"", "more_body": False})

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            try:
                aclose = getattr(self.body_iterator, "aclose", None)
                if aclose is not None:
                    await aclose()  # runs the generator's clean-up (unsubscribe) if it is still open
            finally:
                self._on_close()  # the stream slot is released even if closing the generator failed
