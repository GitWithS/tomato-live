"""Rider location on the tracking stream (ADR-0016), on REAL Postgres and Redis.

- `event: location` frames carry the assigned rider's STORED position (no `id:`, never in order_events):
  order_id, lat, lng (4 decimals), position_at, age_seconds; no rider id.
- Only the order's customer and admins, only while a rider is assigned and the order is READY or PICKED_UP.
  Restaurants (even while READY), riders and outsiders never; nothing before assignment or after the end.
- Never a stale position (older than 60 s) as live; the ETA reports the staleness instead.
- A stored position is sent as soon as the order becomes eligible, without waiting for a new ping.
- Newer positions wake streams through the hub's ONE shared poll (pings send no NOTIFY); a poll wakes only
  streams that send locations and have not considered the newest position.
- On /track, location and ETA frames are on by default; `?include=none` sends the order events only.
"""

import asyncio
import contextlib
import uuid
from typing import Any

import httpx
from sqlalchemy import text

from app.tracking.privacy import rider_location_visible
from app.tracking.router import parse_include
from app.tracking.stream import event_stream
from tests import test_tracking
from tests.conftest import DISPATCH_NEAR as NEAR
from tests.dispatch_support import auth, offers, ready_order, run_jobs, sql
from tests.test_eta import accept, assigned_ready, eta_source, frames_until_quiet, ping, place_order, rider_of
from tests.test_tracking import ADMIN_PRINCIPAL, Collector, as_principal, customer_of, tracking_settings

FRAME_KEYS = {"type", "order_id", "lat", "lng", "position_at", "age_seconds"}

hub = test_tracking.hub  # the shared tracking fixtures (LISTEN hub; real uvicorn server)
spawn_api = test_tracking.spawn_api


def location_stream(db, the_hub, order_id, who, *, location: bool = True, eta: bool = False) -> Collector:
    settings = tracking_settings()
    source = eta_source(db, order_id, who, settings) if eta else None
    return Collector(event_stream(db, the_hub, settings, order_id, who, 0, location=location, eta=source))


def locations(frames: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [f["data"] for f in frames if f.get("event") == "location"]


def event_ids(frames: list[dict[str, Any]]) -> list[str]:
    return [f["id"] for f in frames if "id" in f]


async def set_status(c, order_id, status: str, token: str) -> None:
    resp = await c.post(f"/api/orders/{order_id}/status", json={"status": status}, headers=auth(token))
    assert resp.status_code == 200, resp.text


async def stored_position(db, rider_id: str):
    async with db.connect() as conn:
        return (
            await conn.execute(
                text("SELECT last_lat, last_lng, position_at FROM riders WHERE id = :id"), {"id": rider_id}
            )
        ).one()


async def age_position(db, rider_id: str, seconds: float) -> None:
    """Make the stored observation `seconds` old (both times move together, as one observation)."""
    await sql(
        db,
        "UPDATE riders SET position_at = clock_timestamp() - make_interval(secs => :s), "
        "last_seen_at = clock_timestamp() - make_interval(secs => :s) WHERE id = :id",
        s=seconds,
        id=rider_id,
    )


# ---------- the privacy rule ----------


def test_visibility_rule_by_role_and_status():
    allowed = {(role, status) for role in ("customer", "admin") for status in ("READY", "PICKED_UP")}
    for role in ("customer", "restaurant", "rider", "admin", "unknown"):
        for status in ("PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"):
            assert rider_location_visible(role, status) == ((role, status) in allowed), (role, status)


def test_include_defaults_to_both_and_none_turns_them_off():
    assert parse_include(None) == parse_include("") == {"eta", "location"}
    assert parse_include("none") == set()
    assert parse_include("eta") == {"eta"} and parse_include("location") == {"location"}
    assert parse_include("eta, location") == {"eta", "location"}


# ---------- frames on the stream ----------


async def test_the_customer_gets_the_stored_position_after_assignment_then_each_newer_one(world, hub):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx)
    col = location_stream(db, hub, order_id, customer_of(actors))
    try:
        first = locations(await frames_until_quiet(col))
        lat, lng, _ = await stored_position(db, r0["id"])
        assert len(first) == 1
        frame = first[0]
        assert set(frame) == FRAME_KEYS  # minimal payload: no rider id
        assert frame["type"] == "rider_location" and frame["order_id"] == str(order_id)
        assert (frame["lat"], frame["lng"]) == (round(float(lat), 4), round(float(lng), 4))
        assert isinstance(frame["age_seconds"], int) and frame["age_seconds"] >= 0
        assert frame["position_at"]

        assert await hub.poll_once() == 0  # nothing newer: the poll wakes nobody, no frame is repeated
        assert locations(await frames_until_quiet(col)) == []

        await ping(c, r0, NEAR["lat"] + 0.0031234, NEAR["lng"] + 0.0012345)  # a pinged move, no NOTIFY
        assert await hub.poll_once() == 1  # the shared poll sees the newer position_at
        [moved] = locations(await frames_until_quiet(col))
        assert (moved["lat"], moved["lng"]) == (
            round(NEAR["lat"] + 0.0031234, 4),
            round(NEAR["lng"] + 0.0012345, 4),
        )
        assert moved["position_at"] > frame["position_at"]
    finally:
        await col.close()


async def test_location_frames_have_no_id_and_leave_the_event_frames_unchanged(world, hub):
    c, actors, db, _, ctx = world
    order_id, _ = await assigned_ready(c, actors, db, ctx)
    with_loc = location_stream(db, hub, order_id, customer_of(actors))
    without = location_stream(db, hub, order_id, customer_of(actors), location=False)
    try:
        a, b = await frames_until_quiet(with_loc), await frames_until_quiet(without)
        assert all("id" not in f for f in a if f.get("event") == "location")
        assert [f for f in a if f.get("event") != "location"] == b  # same events, same ids, same order
        assert event_ids(a) == event_ids(b) and locations(b) == []
        async with db.connect() as conn:
            types = (
                await conn.execute(
                    text("SELECT type FROM order_events WHERE order_id = :id"), {"id": order_id}
                )
            ).scalars()
            assert "RIDER_LOCATION" not in set(types)  # never stored as an order event
    finally:
        await with_loc.close()
        await without.close()


async def test_no_location_before_a_rider_is_assigned(world, hub):
    c, actors, db, _, _ = world
    await ping(c, rider_of(actors), NEAR["lat"] + 0.004, NEAR["lng"])  # a nearby, pinging rider
    order_id = await ready_order(c, actors, db)  # READY, no accepted offer: orders.rider_id is NULL
    col = location_stream(db, hub, order_id, customer_of(actors))
    try:
        assert locations(await frames_until_quiet(col)) == []
        await ping(c, rider_of(actors), NEAR["lat"] + 0.005, NEAR["lng"])
        assert await hub.poll_once() == 0  # an unassigned rider's position wakes nobody
    finally:
        await col.close()


async def test_restaurants_never_receive_location_frames_even_while_ready(world, hub):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx)
    restaurant = as_principal(actors["restaurants"][0], "restaurant")
    rest_col = location_stream(db, hub, order_id, restaurant)
    cust_col = location_stream(db, hub, order_id, customer_of(actors))
    try:
        rest_frames = await frames_until_quiet(rest_col)
        assert event_ids(rest_frames) and locations(rest_frames) == []  # READY, rider coming: still none
        assert len(locations(await frames_until_quiet(cust_col))) == 1

        await ping(c, r0, NEAR["lat"] + 0.007, NEAR["lng"])  # a move while READY
        await hub.poll_once()
        assert locations(await frames_until_quiet(rest_col)) == []
        assert len(locations(await frames_until_quiet(cust_col))) == 1

        await set_status(c, order_id, "PICKED_UP", r0["token"])
        await ping(c, r0, NEAR["lat"] + 0.009, NEAR["lng"] + 0.002)
        await hub.poll_once()
        rest_frames = await frames_until_quiet(rest_col)
        assert locations(rest_frames) == [] and "PICKED_UP" in str(rest_frames)  # the event, never the rider
        [after_pickup] = locations(await frames_until_quiet(cust_col))
        assert after_pickup["lat"] == round(NEAR["lat"] + 0.009, 4)
    finally:
        await rest_col.close()
        await cust_col.close()


async def test_the_rider_and_outsiders_never_get_location_frames(world, hub):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx)
    col = location_stream(db, hub, order_id, as_principal(r0, "rider"))
    try:
        frames = await frames_until_quiet(col)
        assert event_ids(frames) and locations(frames) == []  # the rider gets the events, not themselves
    finally:
        await col.close()
    stranger = location_stream(db, hub, order_id, as_principal({"id": str(uuid.uuid4())}, "customer"))
    try:
        assert await frames_until_quiet(stranger) == [{"retry": "3000"}]  # not a party: closed, nothing sent
    finally:
        await stranger.close()


async def test_the_admin_sees_the_rider_while_the_delivery_is_active(world, hub):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx)
    col = location_stream(db, hub, order_id, ADMIN_PRINCIPAL)
    try:
        [frame] = locations(await frames_until_quiet(col))
        assert set(frame) == FRAME_KEYS and frame["order_id"] == str(order_id)
    finally:
        await col.close()


async def test_no_location_once_the_order_has_finished(world, hub):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx)
    await set_status(c, order_id, "PICKED_UP", r0["token"])
    await set_status(c, order_id, "DELIVERED", r0["token"])
    col = location_stream(db, hub, order_id, customer_of(actors))
    try:
        frames = await col.rest()  # a finished order replays and ends
        assert frames[-1] == {"event": "end", "data": {"status": "DELIVERED"}}
        assert locations(frames) == []
    finally:
        await col.close()


async def test_a_live_stream_sends_no_location_after_delivery(world, hub):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx)
    col = location_stream(db, hub, order_id, customer_of(actors))
    try:
        assert len(locations(await frames_until_quiet(col))) == 1
        await set_status(c, order_id, "PICKED_UP", r0["token"])
        await set_status(c, order_id, "DELIVERED", r0["token"])
        await ping(c, r0, NEAR["lat"] + 0.02, NEAR["lng"])  # the rider keeps pinging after delivery
        await hub.poll_once()
        rest = await col.rest()
        assert rest[-1] == {"event": "end", "data": {"status": "DELIVERED"}}
        assert locations(rest) == []
    finally:
        await col.close()


# ---------- stale positions ----------


async def test_a_stale_position_is_never_sent_and_the_eta_reports_it(world, hub):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx)
    await age_position(db, r0["id"], 61)  # older than the 60 s freshness limit
    col = location_stream(db, hub, order_id, customer_of(actors), eta=True)
    try:
        frames = await frames_until_quiet(col)
        assert locations(frames) == []  # no coordinates presented as live
        [eta] = [f["data"] for f in frames if f.get("event") == "eta"]
        assert eta["kind"] == "earliest"  # READY without a usable position: a lower bound, not a guess
        assert eta["rider_position_age_seconds"] >= 61  # and it says how old the position is

        await ping(c, r0, NEAR["lat"] + 0.002, NEAR["lng"])  # the rider comes back
        assert await hub.poll_once() == 1
        frames = await frames_until_quiet(col)
        [fresh] = locations(frames)
        assert fresh["age_seconds"] <= 5 and fresh["lat"] == round(NEAR["lat"] + 0.002, 4)
        assert [f["data"]["kind"] for f in frames if f.get("event") == "eta"] == ["estimate"]
    finally:
        await col.close()


async def test_a_position_within_the_freshness_limit_is_sent_with_its_age(world, hub):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx)
    await age_position(db, r0["id"], 50)
    col = location_stream(db, hub, order_id, customer_of(actors))
    try:
        [frame] = locations(await frames_until_quiet(col))
        assert 50 <= frame["age_seconds"] <= 55  # sent, and honestly dated
    finally:
        await col.close()


# ---------- becoming eligible without a new ping ----------


async def test_assignment_delivers_the_stored_position_without_a_new_ping(world, hub):
    c, actors, db, _, ctx = world
    r0 = rider_of(actors)
    await ping(c, r0, NEAR["lat"] + 0.004, NEAR["lng"])  # the rider's only ping, before assignment
    order_id = await ready_order(c, actors, db)
    col = location_stream(db, hub, order_id, customer_of(actors))
    try:
        assert locations(await frames_until_quiet(col)) == []  # READY, no rider yet
        await run_jobs(ctx)
        [offer] = await offers(db, order_id)
        resp = await c.post(f"/api/riders/{r0['id']}/offers/{offer['id']}/accept", headers=auth(r0["token"]))
        assert resp.status_code == 200, resp.text
        frames = await frames_until_quiet(col)  # woken by RIDER_ASSIGNED, not by a ping
        [frame] = locations(frames)
        _, _, position_at = await stored_position(db, r0["id"])
        assert frame["position_at"] == position_at.isoformat() and frame["lat"] == round(
            NEAR["lat"] + 0.004, 4
        )
    finally:
        await col.close()


async def test_an_assigned_accepted_order_becoming_ready_delivers_the_stored_position(world, hub):
    """Built in SQL: dispatch only assigns READY orders, so a rider on an ACCEPTED order cannot come from
    the API. It checks the stream logic itself: an order that becomes eligible gets the stored position
    at once, although the shared poll already saw (and stopped waking for) that position."""
    c, actors, db, _, _ = world
    r0 = rider_of(actors)
    await ping(c, r0, NEAR["lat"] + 0.003, NEAR["lng"])
    order_id = await place_order(c, actors)
    await accept(c, actors, db, order_id)
    await sql(db, "UPDATE orders SET rider_id = :r WHERE id = :id", r=r0["id"], id=order_id)
    col = location_stream(db, hub, order_id, customer_of(actors))
    try:
        assert locations(await frames_until_quiet(col)) == []  # ACCEPTED: not eligible yet
        assert await hub.poll_once() == 0  # position already considered: no wake-ups every interval
        await set_status(c, order_id, "READY", actors["restaurants"][0]["token"])
        [frame] = locations(await frames_until_quiet(col))  # no new ping was needed
        _, _, position_at = await stored_position(db, r0["id"])
        assert frame["position_at"] == position_at.isoformat()
    finally:
        await col.close()


# ---------- the shared poll ----------


async def test_the_shared_poll_wakes_only_location_streams_that_have_not_seen_the_newest_position(world, hub):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx)
    async with db.connect() as conn:
        head = (
            await conn.execute(text("SELECT event_seq FROM orders WHERE id = :id"), {"id": order_id})
        ).scalar()
    with (
        hub.subscribe(str(order_id), head, location=True) as wants,
        hub.subscribe(str(order_id), head, location=False) as events_only,
    ):
        assert await hub.poll_once() == 1 and wants.wake.is_set() and not events_only.wake.is_set()
        async with db.connect() as conn:
            seen = (
                await conn.execute(text("SELECT position_at FROM riders WHERE id = :id"), {"id": r0["id"]})
            ).scalar()
        wants.wake.clear()
        wants.position_seen = seen  # what the stream records once it has considered this position
        assert await hub.poll_once() == 0  # nothing newer: no wake-up every interval
        await ping(c, r0, NEAR["lat"] + 0.006, NEAR["lng"])
        assert await hub.poll_once() == 1 and wants.wake.is_set() and not events_only.wake.is_set()


# ---------- over real HTTP ----------


async def read_frames(url: str, token: str, until, within: float = 10, then: float = 0.0) -> list[str]:
    """Frames until `until(frames)` holds, then everything else that arrives within `then` seconds."""
    async with (
        httpx.AsyncClient(timeout=httpx.Timeout(10, read=None)) as h,
        h.stream("GET", url, headers=auth(token)) as r,
    ):
        assert r.status_code == 200
        raw = ""
        chunks = r.aiter_text()
        async with asyncio.timeout(within):
            async for chunk in chunks:
                raw += chunk
                if until([f for f in raw.split("\n\n") if f]):
                    break
            else:
                raise AssertionError("stream ended early")
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(then):
                async for chunk in chunks:
                    raw += chunk
        return [f for f in raw.split("\n\n") if f]


async def test_location_and_eta_are_on_by_default_over_real_http(world, spawn_api):
    c, actors, db, _, ctx = world
    order_id, _ = await assigned_ready(c, actors, db, ctx)
    _, base = await spawn_api()
    token = actors["customers"][0]["token"]

    def has_both(frames: list[str]) -> bool:
        return any(f.startswith("event: location") for f in frames) and any(
            f.startswith("event: eta") for f in frames
        )

    frames = await read_frames(f"{base}/api/orders/{order_id}/track", token, has_both)
    loc = next(f for f in frames if f.startswith("event: location"))
    eta = next(f for f in frames if f.startswith("event: eta"))
    assert "\nid:" not in "\n" + loc and "\nid:" not in "\n" + eta
    assert '"type":"rider_location"' in loc and '"type":"eta"' in eta


async def test_include_none_sends_the_order_events_only_over_real_http(world, spawn_api):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx)
    _, base = await spawn_api()
    token = actors["customers"][0]["token"]
    url = f"{base}/api/orders/{order_id}/track?include=none"
    async with db.connect() as conn:
        head = (
            await conn.execute(text("SELECT event_seq FROM orders WHERE id = :id"), {"id": order_id})
        ).scalar()

    def caught_up(frames: list[str]) -> bool:
        return any(f.startswith(f"id: {head}\n") for f in frames)

    frames = await read_frames(url, token, caught_up, then=1.5)  # keep reading: extras come after the replay
    assert any(f.startswith(f"id: {head}\n") for f in frames)
    assert not any(f.startswith(("event: location", "event: eta")) for f in frames)


async def test_include_rejects_none_mixed_with_other_frames(world):
    c, actors, db, _, _ = world
    order_id = await ready_order(c, actors, db)
    token = actors["customers"][0]["token"]
    for bad in ("none,eta", "location,secrets", "NONE"):
        resp = await c.get(f"/api/orders/{order_id}/track?include={bad}", headers=auth(token))
        assert resp.status_code == 400 and resp.json()["error"]["code"] == "INVALID_INCLUDE", bad
