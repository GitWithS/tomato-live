"""Live order tracking (GET /api/orders/{id}/track, ADR-0011) on REAL Postgres.

Two kinds of tests:
- The stream generator driven directly in this process (fast; lets us inspect the pool, count queries,
  control the clock and inject races).
- A REAL uvicorn server in a subprocess for everything about HTTP: framing, headers, reconnect, the stream
  cap, abrupt disconnects, Redis being down, and SIGTERM. (httpx's in-memory ASGI transport collects the
  whole body before returning, so it cannot test a response that stays open.) Writes then come from THIS
  process, so every server test also proves that a NOTIFY crosses processes.

Waits are upper bounds, never sleeps that a pass depends on: where a test proves that a wake-up came from a
notification, the shared safety poll is set to 60 s and the test allows 10 s, so only a notification can make
it. Tests that need the safety poll call `hub.poll_once()` themselves (deterministic), except one test that
checks the background polling task really runs.
"""

import asyncio
import itertools
import json
import os
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import create_async_engine

from app.auth.tokens import Principal, issue_token
from app.core.events import append_event
from app.dispatch.service import next_event_seq
from app.tracking import hub as hub_module
from app.tracking import stream as stream_module
from app.tracking.hub import LISTENER_APP_NAME, TrackingHub, asyncpg_dsn
from app.tracking.privacy import visible_payload
from app.tracking.stream import SSEResponse, event_stream
from tests.conftest import DISPATCH_SETTINGS, TEST_DATABASE_URL, TEST_REDIS_URL, make_settings
from tests.dispatch_support import ITEMS, auth, offers, place, ready_order, run_jobs

FOREVER = 60.0  # a poll/heartbeat interval far longer than any wait in these tests
ADMIN = issue_token(
    uuid.uuid4(),
    "admin",
    secret=DISPATCH_SETTINGS.jwt_secret,
    issuer=DISPATCH_SETTINGS.jwt_issuer,
    ttl_seconds=600,
)
ADMIN_PRINCIPAL = Principal(id=uuid.uuid4(), role="admin")


# ---------- helpers ----------


def tracking_settings(**overrides: Any):
    return make_settings(**{"tracking_heartbeat_seconds": FOREVER, **overrides})


def parse_frame(raw: str) -> dict[str, Any]:
    frame: dict[str, Any] = {}
    for line in raw.splitlines():
        if not line:
            continue
        if line.startswith(":"):
            frame["comment"] = line[1:].strip()
            continue
        field, _, value = line.partition(": ")
        frame[field] = json.loads(value) if field == "data" else value
    return frame


class Collector:
    """Pulls frames from the stream generator in the background, like a fast client would."""

    def __init__(self, gen: AsyncIterator[bytes]) -> None:
        self.gen = gen
        self.queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        self.task = asyncio.create_task(self._pump())

    async def _pump(self) -> None:
        try:
            async for chunk in self.gen:
                await self.queue.put(parse_frame(chunk.decode()))
        finally:
            await self.queue.put(None)  # the generator finished

    async def next(self, within: float = 10.0) -> dict[str, Any] | None:
        return await asyncio.wait_for(self.queue.get(), within)

    async def events(self, n: int) -> list[dict[str, Any]]:
        out = []
        while len(out) < n:
            frame = await self.next()
            assert frame is not None, f"stream ended after {len(out)} of {n} events"
            if "id" in frame:
                out.append(frame)
        return out

    async def rest(self) -> list[dict[str, Any]]:
        """Every remaining frame until the generator finishes."""
        out = []
        while (frame := await self.next()) is not None:
            out.append(frame)
        return out

    async def close(self) -> None:
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)
        await self.gen.aclose()


def new_hub(engine, **kw: Any) -> TrackingHub:
    return TrackingHub(asyncpg_dsn(TEST_DATABASE_URL), engine, **{"poll_seconds": FOREVER, **kw})


@pytest.fixture
async def hub(db):
    h = new_hub(db)  # shared safety poll every 60 s: tests call poll_once() when they need it
    await h.start()
    await asyncio.wait_for(h.listener_ready.wait(), 10)
    yield h
    await h.stop()


@pytest.fixture
async def track(db, hub):
    """track(order_id, who, after=0, engine=, the_hub=, clock=, **settings) -> Collector over event_stream."""
    collectors: list[Collector] = []

    def start(order_id, who: Principal, after: int = 0, engine=None, the_hub=None, clock=None, **overrides):
        extra = {"clock": clock} if clock is not None else {}
        gen = event_stream(
            engine or db, the_hub or hub, tracking_settings(**overrides), order_id, who, after, **extra
        )
        collectors.append(Collector(gen))
        return collectors[-1]

    yield start
    for col in collectors:
        await col.close()


async def until(check: Callable[[], Awaitable[bool]], seconds: float, what: str) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if await check():
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"timed out after {seconds} s waiting for: {what}")


def as_principal(actor: dict, role: str) -> Principal:
    return Principal(id=uuid.UUID(actor["id"]), role=role)


def customer_of(actors) -> Principal:
    return as_principal(actors["customers"][0], "customer")


async def placed_order(c, actors, db) -> uuid.UUID:
    r = await c.post(
        "/api/orders",
        json={
            "restaurant_id": actors["restaurants"][0]["id"],
            "items": ITEMS,
            "delivery": {"lat": 12.98, "lng": 77.6},
        },
        headers={**auth(actors["customers"][0]["token"]), "Idempotency-Key": str(uuid.uuid4())},
    )
    assert r.status_code == 201, r.text
    order_id = uuid.UUID(r.json()["id"])
    async with db.begin() as conn:  # paid, as in ready_order (no event): the restaurant may now accept it
        await conn.execute(text("UPDATE orders SET payment_status = 'PAID' WHERE id = :id"), {"id": order_id})
    return order_id


async def set_status(c, order_id, status: str, token: str, reason: str | None = None) -> None:
    body = {"status": status} | ({"reason": reason} if reason else {})
    r = await c.post(f"/api/orders/{order_id}/status", json=body, headers=auth(token))
    assert r.status_code == 200, r.text


async def add_probe_events(db, order_id, n: int) -> None:
    """Append n events in one transaction, the way the services do (order row locked, gap-free seq)."""
    async with db.begin() as conn:
        await conn.execute(text("SELECT 1 FROM orders WHERE id = :id FOR UPDATE"), {"id": order_id})
        for _ in range(n):
            await append_event(conn, order_id, await next_event_seq(conn, order_id), "PROBE", {})


# ---------- replay, resume, live ----------


async def test_replays_the_full_history_in_seq_order_with_seq_as_the_sse_id(world, track):
    c, actors, db, *_ = world
    order_id = await ready_order(c, actors, db)  # ORDER_PLACED, STATUS_CHANGED x2
    col = track(order_id, customer_of(actors))
    assert (await col.next()) == {"retry": "3000"}
    frames = await col.events(3)
    assert [f["id"] for f in frames] == ["1", "2", "3"]
    assert [f["data"]["seq"] for f in frames] == [1, 2, 3]
    assert [f["data"]["type"] for f in frames] == ["ORDER_PLACED", "STATUS_CHANGED", "STATUS_CHANGED"]
    assert frames[2]["data"]["data"]["to"] == "READY"
    assert all(f["data"]["order_id"] == str(order_id) for f in frames)


async def test_resume_after_last_event_id_sends_only_later_events(world, track):
    c, actors, db, *_ = world
    order_id = await ready_order(c, actors, db)
    col = track(order_id, customer_of(actors), after=2)
    [frame] = await col.events(1)
    assert frame["id"] == "3"
    await set_status(c, order_id, "CANCELLED", ADMIN)  # READY -> CANCELLED (admin only)
    rest = await col.rest()
    assert [f.get("id") for f in rest if "id" in f] == ["4"]  # no duplicate of 1..3


async def test_a_new_event_arrives_by_notification_not_by_the_safety_poll(world, track):
    c, actors, db, redis, ctx = world
    await place(redis, actors["riders"][0]["id"], 300)
    order_id = await ready_order(c, actors, db)
    col = track(order_id, customer_of(actors))  # shared poll and heartbeat: 60 s
    await col.events(3)
    await run_jobs(ctx)  # the dispatch job (worker code) offers the order: OFFER_CREATED, committed + NOTIFY
    [frame] = await col.events(1)  # within 10 s, far below the 60 s poll: only the notification can do it
    assert (frame["id"], frame["data"]["type"]) == ("4", "OFFER_CREATED")


async def test_a_notification_that_arrives_during_a_read_is_not_lost(world, hub, track, monkeypatch):
    """The race between reading and starting to wait. We commit a new event AND wait until the hub has
    delivered its notification while the stream's read is still in progress. The stream must then read
    again at once; if it cleared its wake-up flag after reading, it would sleep for the 60 s poll."""
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    real_read = stream_module.read_snapshot
    injected = False

    async def read_then_commit_an_event(engine, oid, after):
        nonlocal injected
        snap = await real_read(engine, oid, after)
        if not injected:
            injected = True
            with hub.subscribe(str(oid)) as probe:
                await set_status(c, oid, "ACCEPTED", actors["restaurants"][0]["token"])
                await asyncio.wait_for(probe.wake.wait(), 10)  # delivered before the read returns
        return snap

    monkeypatch.setattr(stream_module, "read_snapshot", read_then_commit_an_event)
    col = track(order_id, customer_of(actors))
    frames = await col.events(2)
    assert [f["data"]["type"] for f in frames] == ["ORDER_PLACED", "STATUS_CHANGED"]


async def test_listener_reconnects_after_its_connection_is_killed(world, hub, track):
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    col = track(order_id, customer_of(actors))
    await col.events(1)

    async def listener_pids() -> set[int]:
        async with db.connect() as conn:
            rows = await conn.execute(
                text("SELECT pid FROM pg_stat_activity WHERE application_name = :n"),
                {"n": LISTENER_APP_NAME},
            )
            return set(rows.scalars())

    before = await listener_pids()
    async with db.connect() as conn:
        await conn.execute(
            text("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = :n"),
            {"n": LISTENER_APP_NAME},
        )

    async def replaced() -> bool:
        now = await listener_pids()
        return hub.listener_ready.is_set() and len(now) >= len(before) and not (now & before)

    await until(replaced, 15, "every listener to reconnect on a new connection")
    await set_status(c, order_id, "ACCEPTED", actors["restaurants"][0]["token"])
    [frame] = await col.events(1)  # the shared poll is 60 s: this came through the NEW listener
    assert frame["id"] == "2"


async def test_an_event_committed_while_the_listener_is_down_arrives_when_it_returns(
    world, hub, track, monkeypatch
):
    """Its NOTIFY went to nobody. Reconnecting must wake every stream to re-read, instead of leaving it to the
    60 s safety poll. The reconnect is held at a gate (no timing) so the event surely lands in the gap."""
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    col = track(order_id, customer_of(actors))
    await col.events(1)

    gate = asyncio.Event()
    real_connect = hub_module.asyncpg.connect

    async def gated_connect(*args, **kwargs):
        await gate.wait()
        return await real_connect(*args, **kwargs)

    monkeypatch.setattr(hub_module.asyncpg, "connect", gated_connect)
    async with db.connect() as conn:
        await conn.execute(
            text("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = :n"),
            {"n": LISTENER_APP_NAME},
        )
    await until(lambda: asyncio.sleep(0, not hub.listener_ready.is_set()), 10, "the listener to notice")
    await set_status(c, order_id, "ACCEPTED", actors["restaurants"][0]["token"])  # its NOTIFY is lost
    gate.set()  # let the listener reconnect
    [frame] = await col.events(1)  # within 10 s; the safety poll would take 60 s
    assert frame["id"] == "2"


async def test_a_rolled_back_event_is_never_streamed_and_never_wakes_anyone(world, hub, track):
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    col = track(order_id, customer_of(actors))
    await col.events(1)
    with hub.subscribe(str(order_id), after=1) as probe:
        async with db.connect() as conn:
            tx = await conn.begin()
            await conn.execute(text("SELECT 1 FROM orders WHERE id = :id FOR UPDATE"), {"id": order_id})
            seq = await next_event_seq(conn, order_id)
            await append_event(conn, order_id, seq, "ROLLED_BACK_PROBE", {})
            await tx.rollback()  # neither the event nor its NOTIFY ever happened
        assert await hub.poll_once() == 0  # the shared poll sees nothing new either
        assert not probe.wake.is_set()
    await set_status(c, order_id, "CANCELLED", actors["customers"][0]["token"])
    rest = await col.rest()
    events = [f for f in rest if "id" in f]
    assert [(f["id"], f["data"]["type"]) for f in events] == [("2", "STATUS_CHANGED")]  # seq 2, the real one
    assert rest[-1] == {"event": "end", "data": {"status": "CANCELLED"}}


# ---------- the shared safety poll ----------


async def test_streams_share_one_poll_that_reads_all_orders_in_one_query_and_wakes_only_the_behind(
    world, monkeypatch
):
    """Four streams on three orders, notifications OFF, background poll interval 60 s. New events are
    committed on orders A and B. Then ONE poll runs: it must be ONE query for all tracked orders, it must wake
    only A's two streams and B's stream, and only those streams may read again. No stream reads on a timer."""
    c, actors, db, *_ = world
    engine = create_async_engine(TEST_DATABASE_URL)  # the hub's own engine, so we count only its queries
    statements: list[str] = []
    event.listen(engine.sync_engine, "before_cursor_execute", lambda *a: statements.append(a[2]))
    quiet = new_hub(engine, listen=False)
    await quiet.start()
    poller_tasks = {t for t in asyncio.all_tasks() if t.get_name() == "tracking-poller"}  # a set: no order

    reads: Counter[uuid.UUID] = Counter()
    real_read = stream_module.read_snapshot

    async def counting_read(eng, oid, after):
        reads[oid] += 1
        return await real_read(eng, oid, after)

    monkeypatch.setattr(stream_module, "read_snapshot", counting_read)
    a, b, other = [await placed_order(c, actors, db) for _ in range(3)]
    who = customer_of(actors)
    cols = {
        name: Collector(event_stream(db, quiet, tracking_settings(), oid, who, 0))
        for name, oid in (("a1", a), ("a2", a), ("b", b), ("other", other))
    }
    try:
        for col in cols.values():
            await col.events(1)  # each stream did its first read and is now waiting
        assert reads == {a: 2, b: 1, other: 1}
        assert sorted(quiet.tracked_orders()) == sorted(str(o) for o in (a, b, other))
        # Four streams started no task of their own: the only tracking task is still the hub's one poller.
        assert quiet._poll_task in poller_tasks
        assert {t for t in asyncio.all_tasks() if t.get_name() == "tracking-poller"} == poller_tasks
        tracking_coros = {
            t.get_coro().__qualname__
            for t in asyncio.all_tasks()
            if t.get_coro().__qualname__.startswith(("TrackingHub", "event_stream"))
        }
        assert tracking_coros <= {"TrackingHub._run_poller", "TrackingHub._run_listener"}

        await add_probe_events(db, a, 1)
        await add_probe_events(db, b, 2)
        assert reads == {a: 2, b: 1, other: 1}  # no notifications and no per-stream timers: nobody read

        statements.clear()
        assert await quiet.poll_once() == 3  # a1, a2 and b are behind; `other` is not
        poll_queries = [s for s in statements if "o.event_seq, r.position_at FROM orders o" in s]
        assert len(statements) == len(poll_queries) == 1  # ONE batched query for all three orders

        assert (await cols["a1"].events(1))[0]["id"] == "2"
        assert (await cols["a2"].events(1))[0]["id"] == "2"
        assert [f["id"] for f in await cols["b"].events(2)] == ["2", "3"]
        assert reads[other] == 1  # never woken, never read again
        assert reads[a] == 4 and reads[b] == 2
    finally:
        for col in cols.values():
            await col.close()
        await quiet.stop()
        await engine.dispose()
    assert quiet.tracked_orders() == []  # closed streams unsubscribe


async def test_background_poll_task_delivers_events_when_notifications_are_off(world, db):
    c, actors, *_ = world
    quiet = new_hub(db, listen=False, poll_seconds=0.2)
    await quiet.start()
    order_id = await placed_order(c, actors, db)
    col = Collector(event_stream(db, quiet, tracking_settings(), order_id, customer_of(actors), 1))
    try:
        await col.next()  # retry
        await set_status(c, order_id, "ACCEPTED", actors["restaurants"][0]["token"])
        [frame] = await col.events(1)
        assert frame["id"] == "2"
        assert quiet.polls >= 1
    finally:
        await col.close()
        await quiet.stop()
    assert quiet._poll_task is None  # stopped with the hub


async def test_the_poll_task_runs_no_query_while_nothing_is_tracked(db):
    engine = create_async_engine(TEST_DATABASE_URL)
    statements: list[str] = []
    event.listen(engine.sync_engine, "before_cursor_execute", lambda *a: statements.append(a[2]))
    quiet = new_hub(engine, listen=False, poll_seconds=0.05)
    await quiet.start()
    try:
        # An absence check: the sleep only gives a wrong loop 6 chances to query; passing never depends on it.
        await asyncio.sleep(0.3)
        assert not quiet._poll_task.done()  # the loop is alive...
        assert statements == [] and quiet.polls == 0  # ...and has not queried once
    finally:
        await quiet.stop()
        await engine.dispose()


# ---------- end of stream and the deadline ----------


async def test_all_remaining_events_come_before_end_and_reconnects_get_end_at_once(world, track):
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    who = customer_of(actors)
    col = track(order_id, who)
    await col.events(1)
    await set_status(c, order_id, "CANCELLED", actors["customers"][0]["token"])  # while the stream waits
    rest = await col.rest()
    assert [f.get("id") for f in rest] == ["2", None]
    assert rest[-1] == {"event": "end", "data": {"status": "CANCELLED"}}

    for after, expected_ids in ((2, []), (99, []), (1, ["2"]), (0, ["1", "2"])):
        again = await track(order_id, who, after=after).rest()
        assert again[0] == {"retry": "3000"}
        assert [f["id"] for f in again if "id" in f] == expected_ids, after
        assert again[-1] == {"event": "end", "data": {"status": "CANCELLED"}}


async def test_a_long_backlog_is_sent_in_batches_before_end(world, track, monkeypatch):
    c, actors, db, *_ = world
    monkeypatch.setattr(stream_module, "BATCH", 1)  # every event needs its own read
    order_id = await placed_order(c, actors, db)
    await set_status(c, order_id, "CANCELLED", actors["customers"][0]["token"])
    rest = await track(order_id, customer_of(actors)).rest()
    assert [f.get("id") for f in rest[1:]] == ["1", "2", None]


@pytest.mark.parametrize("batch", [1, 100], ids=["many-small-batches", "one-big-batch"])
async def test_the_deadline_closes_a_stream_that_always_has_more_to_send(world, track, monkeypatch, batch):
    """A finished order with 41 events. The clock is a counter that moves 1 s every time it is read, and the
    maximum is 10 s, so the stream must close long before it has sent everything, without `end`. With
    batch=1 only the check before each read can stop it; with batch=100 all 41 events come from ONE read,
    so only the check before each event can stop it. No sleeping: the clock only moves when read."""
    c, actors, db, *_ = world
    monkeypatch.setattr(stream_module, "BATCH", batch)
    order_id = await placed_order(c, actors, db)
    await add_probe_events(db, order_id, 39)
    await set_status(c, order_id, "CANCELLED", actors["customers"][0]["token"])  # 41 events in total
    ticks = itertools.count()
    rest = await track(
        order_id, customer_of(actors), clock=lambda: float(next(ticks)), tracking_max_stream_seconds=10
    ).rest()
    sent = [f["id"] for f in rest if "id" in f]
    assert 0 < len(sent) < 41
    assert sent == [str(i) for i in range(1, len(sent) + 1)]  # what was sent is in order: resume works
    assert "event" not in rest[-1]  # closed by the deadline, NOT by `end`


async def test_no_database_read_starts_after_the_deadline(world, hub, monkeypatch):
    """Driven step by step with a hand-set clock: after event 1 is sent, the clock jumps past the deadline.
    The stream has more backlog (batch size 1), but it must stop BEFORE reading again, not read and drop."""
    c, actors, db, *_ = world
    monkeypatch.setattr(stream_module, "BATCH", 1)
    order_id = await placed_order(c, actors, db)
    await add_probe_events(db, order_id, 3)
    reads = 0
    real_read = stream_module.read_snapshot

    async def counting_read(eng, oid, after):
        nonlocal reads
        reads += 1
        return await real_read(eng, oid, after)

    monkeypatch.setattr(stream_module, "read_snapshot", counting_read)
    now = 0.0
    settings = tracking_settings(tracking_max_stream_seconds=10)
    gen = event_stream(db, hub, settings, order_id, customer_of(actors), 0, clock=lambda: now)
    assert parse_frame((await gen.__anext__()).decode()) == {"retry": "3000"}
    assert parse_frame((await gen.__anext__()).decode())["id"] == "1"
    assert reads == 1
    now = 11.0  # the deadline passes while event 1 is being sent
    with pytest.raises(StopAsyncIteration):
        await gen.__anext__()
    assert reads == 1  # stopped before the next read


async def test_no_end_event_is_sent_after_the_deadline(world, hub):
    """The order is already CANCELLED and its final event (2) is available. Driven step by step with a
    hand-set clock: the deadline passes while event 2 is being sent, so the stream must close WITHOUT
    `event: end` (the client reconnects with Last-Event-ID: 2 and gets `end` then)."""
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    await set_status(c, order_id, "CANCELLED", actors["customers"][0]["token"])  # final event: seq 2
    now = 0.0
    settings = tracking_settings(tracking_max_stream_seconds=10)
    gen = event_stream(db, hub, settings, order_id, customer_of(actors), 1, clock=lambda: now)
    assert parse_frame((await gen.__anext__()).decode()) == {"retry": "3000"}
    final = parse_frame((await gen.__anext__()).decode())
    assert (final["id"], final["data"]["data"]["to"]) == ("2", "CANCELLED")
    now = 11.0  # the deadline passes while the final event is being sent
    with pytest.raises(StopAsyncIteration):  # closed, and no `event: end` was yielded
        await gen.__anext__()


# ---------- access and privacy ----------


async def full_delivery(world) -> tuple[uuid.UUID, dict, dict]:
    """Rider 0 is offered the order and rejects it, rider 1 accepts and delivers. Returns (order, r0, r1)."""
    c, actors, db, redis, ctx = world
    r0, r1 = actors["riders"][0], actors["riders"][1]
    await place(redis, r0["id"], 300)
    await place(redis, r1["id"], 700)
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    [first] = await offers(db, order_id)
    r = await c.post(
        f"/api/riders/{r0['id']}/offers/{first['id']}/reject",
        json={"reason": "flat tyre near Indiranagar"},
        headers=auth(r0["token"]),
    )
    assert r.status_code == 200, r.text
    await run_jobs(ctx)
    second = (await offers(db, order_id))[-1]
    r = await c.post(f"/api/riders/{r1['id']}/offers/{second['id']}/accept", headers=auth(r1["token"]))
    assert r.status_code == 200, r.text
    await set_status(c, order_id, "PICKED_UP", r1["token"], reason="parcel was leaking")
    await set_status(c, order_id, "DELIVERED", r1["token"], reason="left with guard, flat 12B")
    return order_id, r0, r1


async def test_non_admins_never_see_other_riders_or_free_text_but_admins_see_everything(world, track):
    order_id, r0, r1 = await full_delivery(world)
    _, actors, db, *_ = world
    parties = {
        "customer": customer_of(actors),
        "restaurant": as_principal(actors["restaurants"][0], "restaurant"),
        "rider": as_principal(r1, "rider"),
    }
    for role, who in parties.items():
        rest = await track(order_id, who).rest()
        raw = json.dumps(rest)
        for secret in (r0["id"], "flat tyre", "parcel was leaking", "flat 12B", '"reason"'):
            assert secret not in raw, (role, secret)
        by_type = {f["data"]["type"]: f["data"]["data"] for f in rest if "id" in f}
        assert by_type["OFFER_REJECTED"] == {}
        assert set(by_type["OFFER_CREATED"]) == {"attempt", "expires_at"}
        assert by_type["RIDER_ASSIGNED"] == {"rider_id": r1["id"]}
        assert by_type["STATUS_CHANGED"] == {"from": "PICKED_UP", "to": "DELIVERED", "by_role": "rider"}
        assert rest[-1] == {"event": "end", "data": {"status": "DELIVERED"}}

    admin = [f["data"] for f in await track(order_id, ADMIN_PRINCIPAL).rest() if "id" in f]
    rejected = next(d["data"] for d in admin if d["type"] == "OFFER_REJECTED")
    assert rejected["rider_id"] == r0["id"] and rejected["reason"] == "flat tyre near Indiranagar"
    delivered = next(
        d["data"] for d in admin if d["type"] == "STATUS_CHANGED" and d["data"]["to"] == "DELIVERED"
    )
    assert delivered["reason"] == "left with guard, flat 12B"

    async with db.connect() as conn:  # the stored events are untouched: filtering is only a view
        stored = (
            await conn.execute(
                text(
                    "SELECT payload FROM order_events "
                    "WHERE order_id = :id AND payload ? 'reason' ORDER BY seq"
                ),
                {"id": order_id},
            )
        ).scalars()
        reasons = [p["reason"] if isinstance(p, dict) else json.loads(p)["reason"] for p in stored]
    assert "left with guard, flat 12B" in reasons and "flat tyre near Indiranagar" in reasons


def test_an_unknown_event_type_is_sent_with_an_empty_payload_to_non_admins():
    secret = {"rider_id": "x", "anything": 1}
    assert visible_payload("customer", "SOMETHING_NEW", secret) == {}
    assert visible_payload("admin", "SOMETHING_NEW", secret) == secret


async def test_a_stream_closes_if_the_caller_stops_being_a_party(world, track):
    """Cannot happen today (orders.rider_id is only ever set once, from NULL), so we force it with SQL to
    prove the re-check on every read: the stream closes without sending the new event and without `end`."""
    c, actors, db, redis, ctx = world
    r0, r1 = actors["riders"][0], actors["riders"][1]
    await place(redis, r1["id"], 300)
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    [offer] = await offers(db, order_id)
    r = await c.post(f"/api/riders/{r1['id']}/offers/{offer['id']}/accept", headers=auth(r1["token"]))
    assert r.status_code == 200, r.text
    col = track(order_id, as_principal(r1, "rider"))
    await col.events(5)  # placed, accepted, ready, offer created, rider assigned
    async with db.begin() as conn:  # a hypothetical future reassignment, plus an event that wakes the stream
        await conn.execute(
            text("UPDATE orders SET rider_id = :r WHERE id = :id"), {"r": r0["id"], "id": order_id}
        )
        await append_event(conn, order_id, await next_event_seq(conn, order_id), "PROBE", {"secret": 1})
    assert await col.rest() == []


# ---------- waiting: heartbeat, duration, shutdown, no pooled connection ----------


async def test_heartbeats_while_idle_and_no_pooled_connection_is_held_while_waiting(world, hub, track):
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    engine = create_async_engine(TEST_DATABASE_URL, pool_size=2)
    try:
        col = track(order_id, customer_of(actors), engine=engine, tracking_heartbeat_seconds=0.2)
        await col.events(1)
        for _ in range(3):  # a ping is sent from inside the waiting loop: check the pool right then
            frame = await col.next(within=5)
            assert frame == {"comment": "ping"}
            assert engine.pool.checkedout() == 0
    finally:
        await engine.dispose()


async def test_stream_ends_after_its_maximum_duration_without_an_end_event(world, track):
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    rest = await track(order_id, customer_of(actors), tracking_max_stream_seconds=0.5).rest()
    assert [f.get("id") for f in rest] == [None, "1"]  # retry, event 1, then closed: client reconnects


async def test_hub_shutdown_ends_waiting_streams_at_once_and_stops_its_tasks(world, db):
    c, actors, *_ = world
    h = new_hub(db)
    await h.start()
    order_id = await placed_order(c, actors, db)
    col = Collector(event_stream(db, h, tracking_settings(), order_id, customer_of(actors), 0))
    try:
        await col.events(1)
        listen_task, poll_task = h._listen_task, h._poll_task
        await h.stop()
        assert await col.next(within=5) is None
        assert listen_task.done() and poll_task.done()
    finally:
        await col.close()


# ---------- SSEResponse: slow clients and guaranteed slot release ----------


async def test_a_client_that_stops_reading_is_cut_off_and_its_slot_released():
    released = []

    async def endless() -> AsyncIterator[bytes]:
        while True:
            yield b": ping\n\n"

    async def stuck_send(message) -> None:
        if message["type"] == "http.response.body":
            await asyncio.Event().wait()  # the socket buffer is full and the client never reads

    async def no_disconnect():
        await asyncio.Event().wait()

    response = SSEResponse(endless(), send_timeout=0.2, on_close=lambda: released.append(True))
    scope = {"type": "http", "asgi": {"spec_version": "2.3"}}
    await asyncio.wait_for(response(scope, no_disconnect, stuck_send), 5)
    assert released == [True]


async def test_the_slot_is_released_even_if_closing_the_generator_fails():
    released = []

    class BrokenBody:
        def __aiter__(self):
            return self

        async def __anext__(self) -> bytes:
            raise StopAsyncIteration

        async def aclose(self) -> None:
            raise RuntimeError("aclose failed")

    async def send(_message) -> None:
        return None

    async def no_disconnect():
        await asyncio.Event().wait()

    response = SSEResponse(BrokenBody(), send_timeout=1, on_close=lambda: released.append(True))
    with pytest.raises(RuntimeError, match="aclose failed"):
        await response({"type": "http", "asgi": {"spec_version": "2.3"}}, no_disconnect, send)
    assert released == [True]


# ---------- HTTP errors (no stream opened) ----------


async def test_bad_last_event_id_is_rejected(world):
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    for bad in ("abc", "-1", "1.5", "1e3", "0x10", "99999999999"):
        r = await c.get(f"/api/orders/{order_id}/track", headers={**auth(ADMIN), "Last-Event-ID": bad})
        assert r.status_code == 400, (bad, r.text)
        assert r.json()["error"]["code"] == "INVALID_LAST_EVENT_ID"


async def test_only_parties_to_the_order_may_track_it(world):
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    url = f"/api/orders/{order_id}/track"
    assert (await c.get(url)).status_code == 401
    stranger = issue_token(
        uuid.uuid4(),
        "customer",
        secret=DISPATCH_SETTINGS.jwt_secret,
        issuer=DISPATCH_SETTINGS.jwt_issuer,
        ttl_seconds=600,
    )
    for token in (stranger, actors["riders"][0]["token"]):  # an unassigned rider is not a party either
        r = await c.get(url, headers=auth(token))
        assert (r.status_code, r.json()["error"]["code"]) == (404, "ORDER_NOT_FOUND")
    assert (await c.get(f"/api/orders/{uuid.uuid4()}/track", headers=auth(ADMIN))).status_code == 404
    assert (await c.get(f"{url}?access_token={actors['customers'][0]['token']}")).status_code == 401


# ---------- a REAL server ----------


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def spawn_api():
    """Start a real uvicorn server on the test database; it is killed at the end of the test."""
    procs: list[subprocess.Popen] = []

    async def start(**extra_env: str) -> tuple[subprocess.Popen, str]:
        port = free_port()
        log = tempfile.TemporaryFile(mode="w+")  # noqa: SIM115 - closed below
        env = {
            **os.environ,
            "APP_ENV": "test",
            "DATABASE_URL": TEST_DATABASE_URL,
            "REDIS_URL": TEST_REDIS_URL,
            "JWT_SECRET": DISPATCH_SETTINGS.jwt_secret,
            "TRACKING_POLL_SECONDS": str(FOREVER),
            "TRACKING_HEARTBEAT_SECONDS": str(FOREVER),
            **extra_env,
        }
        argv = [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(port)]
        proc = subprocess.Popen(argv, env=env, stdout=log, stderr=subprocess.STDOUT)  # noqa: S603, ASYNC220
        proc.log = log  # type: ignore[attr-defined]
        procs.append(proc)
        base = f"http://127.0.0.1:{port}"

        async def up() -> bool:
            try:
                async with httpx.AsyncClient() as h:
                    return (await h.get(f"{base}/health/live")).status_code == 200
            except httpx.TransportError:
                return False

        await until(up, 30, "the API server to start")
        return proc, base

    yield start
    for proc in procs:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)
        proc.log.close()  # type: ignore[attr-defined]


@asynccontextmanager
async def http_stream(base: str, order_id, token: str, last_event_id: str | None = None):
    """Order events only (`?include=none`): these tests check replay and reconnects frame by frame; the
    default location/ETA frames (ADR-0016) are covered in tests/test_tracking_location.py."""
    headers = auth(token) | ({"Last-Event-ID": last_event_id} if last_event_id else {})
    url = f"{base}/api/orders/{order_id}/track?include=none"
    async with (
        httpx.AsyncClient(timeout=httpx.Timeout(10, read=None)) as h,
        h.stream("GET", url, headers=headers) as r,
    ):
        lines = r.aiter_lines()

        async def frames() -> AsyncIterator[dict[str, Any]]:
            buf: list[str] = []
            async for line in lines:
                if line:
                    buf.append(line)
                elif buf:
                    yield parse_frame("\n".join(buf))
                    buf = []

        yield r, frames()


async def drain(frames: AsyncIterator[dict[str, Any]], within: float = 10) -> list[dict[str, Any]]:
    """Every frame until the server closes the stream; fails if that takes longer than `within`."""
    async with asyncio.timeout(within):
        return [f async for f in frames]


async def take(frames: AsyncIterator[dict[str, Any]], n: int, within: float = 10) -> list[dict[str, Any]]:
    out = []
    async with asyncio.timeout(within):
        async for f in frames:
            out.append(f)
            if len(out) == n:
                break
    return out


async def slot_free(base: str, order_id, token: str) -> bool:
    """True if the server accepts a new stream right now (it is then closed again at once)."""
    async with httpx.AsyncClient(timeout=httpx.Timeout(5, read=1)) as h:
        try:
            async with h.stream("GET", f"{base}/api/orders/{order_id}/track", headers=auth(token)) as r:
                return r.status_code == 200
        except httpx.ReadTimeout:
            return False


async def test_http_stream_across_processes_with_reconnect(world, spawn_api):
    c, actors, db, *_ = world
    order_id = await ready_order(c, actors, db)
    _, base = await spawn_api()
    customer = actors["customers"][0]["token"]
    async with http_stream(base, order_id, customer) as (r, frames):
        assert r.status_code == 200
        assert r.headers["content-type"].startswith("text/event-stream")
        assert r.headers["cache-control"] == "no-cache"
        first = await take(frames, 4)
        assert [f.get("id") for f in first] == [None, "1", "2", "3"]
        await set_status(c, order_id, "CANCELLED", ADMIN)  # written by THIS process; server polls every 60 s
        rest = await drain(frames)  # within 10 s although the server polls every 60 s: only NOTIFY can do it
        assert [f.get("id") for f in rest] == ["4", None]
        assert rest[-1] == {"event": "end", "data": {"status": "CANCELLED"}}

    async with http_stream(base, order_id, customer, last_event_id="4") as (r, frames):
        assert await drain(frames) == [
            {"retry": "3000"},
            {"event": "end", "data": {"status": "CANCELLED"}},
        ]


async def test_tracking_works_with_redis_down(world, spawn_api):
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    _, base = await spawn_api(REDIS_URL="redis://127.0.0.1:1/0")  # nothing listens on port 1
    restaurant = actors["restaurants"][0]["token"]
    async with http_stream(base, order_id, actors["customers"][0]["token"]) as (r, frames):
        assert r.status_code == 200
        await take(frames, 2)
        async with httpx.AsyncClient() as h:  # a status change through the Redis-less server itself
            resp = await h.post(
                f"{base}/api/orders/{order_id}/status", json={"status": "CANCELLED"}, headers=auth(restaurant)
            )
            assert resp.status_code == 200, resp.text
        rest = await drain(frames)
        assert [f.get("id") for f in rest] == ["2", None]


async def test_stream_cap_returns_503_and_a_closed_stream_frees_its_slot(world, spawn_api):
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    _, base = await spawn_api(TRACKING_MAX_STREAMS="2")
    customer = actors["customers"][0]["token"]
    url = f"{base}/api/orders/{order_id}/track"
    async with http_stream(base, order_id, customer) as (_, f1):
        await take(f1, 2)
        async with http_stream(base, order_id, customer) as (_, f2):
            await take(f2, 2)
            async with httpx.AsyncClient() as h:
                r = await h.get(url, headers=auth(customer))
            assert r.status_code == 503
            assert r.headers["retry-after"] == "5"
            assert r.json()["error"]["code"] == "TOO_MANY_STREAMS"

    await until(lambda: slot_free(base, order_id, customer), 10, "closed streams to give their slots back")


async def test_an_abrupt_disconnect_releases_the_slot_for_the_next_client(world, spawn_api):
    """A client that vanishes with a TCP reset (no clean close at all) must not keep its slot."""
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    _, base = await spawn_api(TRACKING_MAX_STREAMS="1")
    customer = actors["customers"][0]["token"]
    port = int(base.rsplit(":", 1)[1])
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(
        f"GET /api/orders/{order_id}/track HTTP/1.1\r\nHost: 127.0.0.1\r\n"
        f"Authorization: Bearer {customer}\r\n\r\n".encode()
    )
    await writer.drain()
    head = await asyncio.wait_for(reader.readuntil(b"id: 1\n"), 10)  # streaming, holding the only slot
    assert head.startswith(b"HTTP/1.1 200")
    assert not await slot_free(base, order_id, customer)  # 503 while it is held

    sock = writer.get_extra_info("socket")
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))  # close = RST
    writer.transport.abort()

    await until(lambda: slot_free(base, order_id, customer), 10, "the reset stream to give its slot back")
    assert await slot_free(base, order_id, customer)  # and again: the slot really is reusable


async def test_sigterm_ends_open_streams_and_the_server_exits(world, spawn_api):
    c, actors, db, *_ = world
    order_id = await placed_order(c, actors, db)
    proc, base = await spawn_api()
    async with http_stream(base, order_id, actors["customers"][0]["token"]) as (_, frames):
        await take(frames, 2)
        proc.send_signal(signal.SIGTERM)
        rest = await drain(frames)  # the server ends the stream (no `end`: the order is not over)
        assert rest == []
    await until(lambda: asyncio.sleep(0, proc.poll() is not None), 10, "the server process to exit")
