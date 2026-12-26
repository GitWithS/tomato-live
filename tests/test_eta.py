"""Milestone 2: rider position in Postgres and ETA estimates (ADR-0014), on REAL Postgres and Redis.

- The model is a pure function: tested directly with fixed times (no sleeps, no clock).
- The ping stores (lat, lng, position_at) as ONE observation, timed after the rider's row lock.
- GET /api/orders/{id}/eta: same access rule as the order, no coordinates for any role, recomputed per call.
- SSE `eta` frames only with ?include=eta: no `id:`, never in order_events, never after the order finished,
  and never just because a fresh ping moved `rider_position_at`.
"""

import asyncio
import dataclasses
import json
import math
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.auth.tokens import Principal
from app.eta.geo import EARTH_RADIUS_M, haversine_m, valid_point
from app.eta.model import EtaFacts, compute_eta, make_leg, materially_changed
from app.eta.service import order_eta
from app.riders import presence
from app.riders.presence import POSITION_VERSIONS_KEY, POSITIONS_KEY, ping_sql
from app.tracking.stream import event_stream
from tests import test_tracking
from tests.conftest import DISPATCH_NEAR as NEAR
from tests.conftest import TEST_DATABASE_URL, make_settings
from tests.dispatch_support import ITEMS, auth, offers, ready_order, rider, run_jobs, sql
from tests.test_tracking import ADMIN, Collector, customer_of, tracking_settings

hub = test_tracking.hub  # the shared tracking fixtures (LISTEN hub; real uvicorn server)
spawn_api = test_tracking.spawn_api

NOW = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
S = make_settings()  # defaults: 20 km/h, road factor 1.3, 60 s freshness, 20/5 prep samples, 30 s change
RESTAURANT = (12.9716, 77.5946)
CUSTOMER = (12.98, 77.60)
NORTH_1KM = 1000 / 111_195.0  # degrees of latitude per km (approximately)
COORD_KEYS = {"lat", "lng", "latitude", "longitude", "lon", "last_lat", "last_lng"}


def facts(**overrides: Any) -> EtaFacts:
    base: dict[str, Any] = {
        "order_status": "READY",
        "payment_status": "PAID",
        "rider_assigned": False,
        "restaurant": RESTAURANT,
        "delivery": CUSTOMER,
        "rider_position": None,
        "rider_position_at": None,
        "accepted_at": NOW - timedelta(minutes=5),
        "delivered_at": None,
        "cancelled_at": None,
        "prep_default_seconds": 900,
        "prep_history_seconds": None,
        "prep_history_samples": 0,
    }
    return EtaFacts(**(base | overrides))


def with_rider(age_s: float = 4, position=(RESTAURANT[0] + 2 * NORTH_1KM, RESTAURANT[1]), **kw) -> EtaFacts:
    return facts(
        rider_assigned=True, rider_position=position, rider_position_at=NOW - timedelta(seconds=age_s), **kw
    )


def leg(name, a, b):
    return make_leg(name, a, b, S)


# ---------- distance ----------


def test_one_degree_of_latitude_and_antipodes():
    assert haversine_m(0, 0, 1, 0) == pytest.approx(math.pi / 180 * EARTH_RADIUS_M, rel=1e-12)
    assert haversine_m(0, 0, 1, 0) == pytest.approx(111_195.08, abs=0.01)
    assert haversine_m(0, 0, 0, 180) == pytest.approx(math.pi * EARTH_RADIUS_M, rel=1e-12)
    assert haversine_m(90, 0, -90, 0) == pytest.approx(math.pi * EARTH_RADIUS_M, rel=1e-12)


def test_a_bengaluru_pair_matches_the_spherical_law_of_cosines():
    (a, b), (c, d) = RESTAURANT, CUSTOMER
    p1, p2, dl = math.radians(a), math.radians(c), math.radians(d - b)
    expected = EARTH_RADIUS_M * math.acos(
        math.sin(p1) * math.sin(p2) + math.cos(p1) * math.cos(p2) * math.cos(dl)
    )
    assert haversine_m(a, b, c, d) == pytest.approx(expected, rel=1e-6)  # acos loses digits at 1 km
    assert 1000 < haversine_m(a, b, c, d) < 1200  # about 1.1 km apart


def test_zero_distance_and_symmetry():
    assert haversine_m(*RESTAURANT, *RESTAURANT) == 0.0
    assert haversine_m(*RESTAURANT, *CUSTOMER) == haversine_m(*CUSTOMER, *RESTAURANT)


@pytest.mark.parametrize(
    ("lat", "lng"),
    [
        (float("nan"), 77.0),
        (12.0, float("inf")),
        (float("-inf"), 77.0),
        (90.0001, 0.0),
        (0.0, -180.0001),
        (None, 77.0),
        ("12.9", 77.0),
        (True, 77.0),
    ],
)
def test_invalid_points_are_rejected_without_raising(lat, lng):
    assert valid_point(lat, lng) is False
    assert make_leg("restaurant_to_customer", (lat, lng), CUSTOMER, S) is None


def test_valid_points_include_the_edges_and_integers():
    assert valid_point(90, 180) and valid_point(-90, -180) and valid_point(0, 0)


def test_road_distance_is_kept_separate_and_seconds_round_up():
    settings = make_settings(eta_rider_speed_kmh=36.0, eta_road_factor=1.5)  # 10 m/s
    one = make_leg("restaurant_to_customer", (0.0, 0.0), (1.0, 0.0), settings)
    assert one.straight_line_m == pytest.approx(111_195.08, abs=0.01)
    assert one.road_m == pytest.approx(one.straight_line_m * 1.5)
    assert one.seconds == math.ceil(one.road_m / 10) == 16_680  # 16 679.26 s rounds UP
    tiny = make_leg("restaurant_to_customer", (0.0, 0.0), (0.0000001, 0.0), settings)
    assert tiny.seconds == 1  # a few centimetres still take one whole second
    assert make_leg("restaurant_to_customer", RESTAURANT, RESTAURANT, settings).seconds == 0


# ---------- settings ----------


@pytest.mark.parametrize(
    "bad",
    [
        {"eta_rider_speed_kmh": 0},
        {"eta_rider_speed_kmh": -5},
        {"eta_road_factor": 0.9},
        {"eta_road_factor": 0},
        {"eta_position_max_age_seconds": 0},
        {"eta_prep_min_samples": 0},
        {"eta_prep_history_size": 4, "eta_prep_min_samples": 5},
        {"eta_sse_min_change_seconds": -1},
    ],
)
def test_invalid_eta_settings_are_refused_at_startup(bad):
    with pytest.raises(ValidationError):
        make_settings(**bad)


def test_default_eta_settings():
    assert (S.eta_rider_speed_kmh, S.eta_road_factor, S.eta_position_max_age_seconds) == (20.0, 1.3, 60.0)
    assert (S.eta_prep_history_size, S.eta_prep_min_samples, S.eta_sse_min_change_seconds) == (20, 5, 30.0)


# ---------- the model, state by state ----------


def test_finished_orders_have_no_estimate():
    done = compute_eta(facts(order_status="DELIVERED", delivered_at=NOW), NOW, S)
    assert (done.kind, done.reason, done.finished_at, done.estimated_arrival_at) == (
        "none",
        "delivered",
        NOW,
        None,
    )
    gone = compute_eta(facts(order_status="CANCELLED", cancelled_at=NOW), NOW, S)
    assert (gone.kind, gone.reason, gone.finished_at) == ("none", "cancelled", NOW)


def test_placed_orders_wait_for_payment_or_the_restaurant():
    assert (
        compute_eta(facts(order_status="PLACED", payment_status="PENDING"), NOW, S).reason
        == "awaiting_payment"
    )
    paid = compute_eta(facts(order_status="PLACED"), NOW, S)
    assert (paid.kind, paid.reason, paid.legs) == ("none", "awaiting_restaurant", ())


def test_accepted_uses_the_default_prep_time_without_enough_history():
    eta = compute_eta(
        facts(order_status="ACCEPTED", prep_history_seconds=300.0, prep_history_samples=4), NOW, S
    )
    to_customer = leg("restaurant_to_customer", RESTAURANT, CUSTOMER)
    ready = NOW - timedelta(minutes=5) + timedelta(seconds=900)
    assert (eta.kind, eta.reason) == ("earliest", "rider_not_assigned")
    assert (eta.prep.basis, eta.prep.seconds, eta.prep.samples, eta.prep.overdue) == (
        "restaurant_default",
        900,
        4,
        False,
    )
    assert eta.estimated_ready_at == ready
    assert eta.estimated_arrival_at == ready + timedelta(seconds=to_customer.seconds)
    assert eta.remaining_seconds == 600 + to_customer.seconds
    assert [x.leg for x in eta.legs] == ["restaurant_to_customer"]


def test_accepted_uses_the_restaurants_history_with_five_samples():
    eta = compute_eta(
        facts(order_status="ACCEPTED", prep_history_seconds=600.4, prep_history_samples=5), NOW, S
    )
    assert (eta.prep.basis, eta.prep.seconds, eta.prep.samples) == (
        "restaurant_history",
        601,
        5,
    )  # rounded up
    assert eta.estimated_ready_at == NOW - timedelta(minutes=5) + timedelta(seconds=601)


def test_overdue_prep_counts_as_zero_remaining_and_is_flagged():
    eta = compute_eta(facts(order_status="ACCEPTED", accepted_at=NOW - timedelta(hours=1)), NOW, S)
    to_customer = leg("restaurant_to_customer", RESTAURANT, CUSTOMER)
    assert eta.prep.overdue is True
    assert eta.estimated_arrival_at == NOW + timedelta(seconds=to_customer.seconds)


def test_accepted_without_an_acceptance_time_has_no_estimate():
    eta = compute_eta(facts(order_status="ACCEPTED", accepted_at=None), NOW, S)
    assert (eta.kind, eta.reason) == ("none", "missing_timestamps")


def test_accepted_with_an_assigned_fresh_rider_waits_for_the_later_of_travel_and_prep():
    eta = compute_eta(with_rider(order_status="ACCEPTED"), NOW, S)
    to_restaurant = leg("rider_to_restaurant", with_rider().rider_position, RESTAURANT)
    to_customer = leg("restaurant_to_customer", RESTAURANT, CUSTOMER)
    pickup = max(NOW + timedelta(seconds=to_restaurant.seconds), NOW + timedelta(seconds=600))
    assert eta.kind == "estimate"
    assert eta.estimated_arrival_at == pickup + timedelta(seconds=to_customer.seconds)


def test_ready_without_a_rider_is_an_earliest_estimate():
    eta = compute_eta(facts(), NOW, S)
    to_customer = leg("restaurant_to_customer", RESTAURANT, CUSTOMER)
    assert (eta.kind, eta.reason, eta.prep, eta.estimated_ready_at) == (
        "earliest",
        "rider_not_assigned",
        None,
        None,
    )
    assert eta.estimated_arrival_at == NOW + timedelta(seconds=to_customer.seconds)
    assert (eta.rider_position_at, eta.rider_position_age_seconds) == (None, None)


def test_ready_with_a_fresh_rider_position_is_a_full_estimate():
    eta = compute_eta(with_rider(age_s=4), NOW, S)
    to_restaurant = leg("rider_to_restaurant", with_rider().rider_position, RESTAURANT)
    to_customer = leg("restaurant_to_customer", RESTAURANT, CUSTOMER)
    assert (eta.kind, eta.reason) == ("estimate", None)
    assert [x.leg for x in eta.legs] == ["rider_to_restaurant", "restaurant_to_customer"]
    assert eta.remaining_seconds == to_restaurant.seconds + to_customer.seconds
    assert (eta.rider_position_at, eta.rider_position_age_seconds) == (NOW - timedelta(seconds=4), 4)


@pytest.mark.parametrize("age", [0, 59.9, 60])
def test_a_position_up_to_the_freshness_limit_is_used(age):
    assert compute_eta(with_rider(age_s=age), NOW, S).kind == "estimate"


@pytest.mark.parametrize(
    "rider_facts",
    [
        pytest.param(with_rider(age_s=61), id="stale"),
        pytest.param(facts(rider_assigned=True), id="no-position-yet"),
        pytest.param(with_rider(position=(float("nan"), 77.6)), id="invalid-position"),
    ],
)
def test_ready_without_a_usable_rider_position_falls_back_to_earliest(rider_facts):
    eta = compute_eta(rider_facts, NOW, S)
    assert (eta.kind, eta.reason) == ("earliest", "rider_position_unavailable")
    assert [x.leg for x in eta.legs] == ["restaurant_to_customer"]


def test_a_stale_position_still_reports_its_age():
    eta = compute_eta(with_rider(age_s=95), NOW, S)
    assert eta.rider_position_age_seconds == 95 and eta.rider_position_at == NOW - timedelta(seconds=95)


def test_picked_up_with_a_fresh_position_goes_straight_to_the_customer():
    position = (CUSTOMER[0] + 3 * NORTH_1KM, CUSTOMER[1])
    eta = compute_eta(with_rider(order_status="PICKED_UP", position=position), NOW, S)
    to_customer = leg("rider_to_customer", position, CUSTOMER)
    assert (eta.kind, [x.leg for x in eta.legs]) == ("estimate", ["rider_to_customer"])
    assert eta.estimated_arrival_at == NOW + timedelta(seconds=to_customer.seconds)


@pytest.mark.parametrize(
    "rider_facts",
    [
        pytest.param(with_rider(age_s=61, order_status="PICKED_UP"), id="stale"),
        pytest.param(facts(order_status="PICKED_UP", rider_assigned=True), id="missing"),
    ],
)
def test_picked_up_without_a_fresh_position_has_no_estimate(rider_facts):
    eta = compute_eta(rider_facts, NOW, S)
    assert (eta.kind, eta.reason, eta.estimated_arrival_at) == ("none", "rider_position_unavailable", None)


@pytest.mark.parametrize(
    "bad",
    [
        pytest.param({"restaurant": (float("nan"), 77.6)}, id="restaurant-nan"),
        pytest.param({"delivery": (12.98, 200.0)}, id="delivery-out-of-range"),
        pytest.param({"delivery": (None, None)}, id="delivery-missing"),
    ],
)
@pytest.mark.parametrize("status", ["ACCEPTED", "READY"])
def test_invalid_order_coordinates_give_no_estimate_and_no_exception(bad, status):
    eta = compute_eta(facts(order_status=status, **bad), NOW, S)
    assert (eta.kind, eta.reason, eta.legs) == ("none", "invalid_coordinates", ())


def test_picked_up_with_an_invalid_delivery_point_has_no_estimate():
    eta = compute_eta(with_rider(order_status="PICKED_UP", delivery=(91.0, 0.0)), NOW, S)
    assert (eta.kind, eta.reason) == ("none", "invalid_coordinates")


def test_an_unknown_status_is_never_guessed():
    assert compute_eta(facts(order_status="TELEPORTED"), NOW, S).kind == "none"


def test_remaining_seconds_round_up_and_never_go_negative():
    eta = compute_eta(facts(), NOW + timedelta(microseconds=1), S)
    assert eta.remaining_seconds == leg("restaurant_to_customer", RESTAURANT, CUSTOMER).seconds
    assert compute_eta(with_rider(age_s=-3), NOW, S).rider_position_age_seconds == 0  # clock noise


# ---------- when an ETA counts as changed (SSE deduplication) ----------


def test_a_newer_position_alone_is_not_a_change():
    a = compute_eta(with_rider(age_s=10), NOW, S)
    b = compute_eta(with_rider(age_s=0), NOW, S)  # same place, newer ping
    assert a.rider_position_at != b.rider_position_at
    assert materially_changed(a, b, 30) is False


def test_arrival_changes_count_from_the_threshold():
    a = compute_eta(facts(), NOW, S)
    assert materially_changed(a, compute_eta(facts(), NOW + timedelta(seconds=29), S), 30) is False
    assert materially_changed(a, compute_eta(facts(), NOW + timedelta(seconds=30), S), 30) is True
    assert materially_changed(a, compute_eta(facts(), NOW + timedelta(seconds=1), S), 0) is True


@pytest.mark.parametrize(
    "other",
    [
        pytest.param(with_rider(), id="kind-and-legs"),
        pytest.param(facts(rider_assigned=True), id="reason"),
        pytest.param(facts(order_status="ACCEPTED"), id="status-and-prep"),
    ],
)
def test_structural_changes_always_count(other):
    assert materially_changed(compute_eta(facts(), NOW, S), compute_eta(other, NOW, S), 3600) is True


def test_prep_becoming_overdue_counts_and_the_first_eta_always_counts():
    before = compute_eta(facts(order_status="ACCEPTED"), NOW, S)
    after = compute_eta(facts(order_status="ACCEPTED"), NOW + timedelta(minutes=11), S)
    assert (before.prep.overdue, after.prep.overdue) == (False, True)
    assert materially_changed(before, after, 3600) is True
    assert materially_changed(None, before, 3600) is True


# ---------- the ping: one observation, after the row lock ----------


def rider_of(actors, i: int = 0) -> dict:
    return actors["riders"][i]


async def ping(c, r: dict, lat: float, lng: float, expect: int = 200):
    resp = await c.post(
        f"/api/riders/{r['id']}/location", json={"lat": lat, "lng": lng}, headers=auth(r["token"])
    )
    assert resp.status_code == expect, resp.text
    return resp


async def test_a_ping_stores_the_position_as_one_observation(world):
    c, actors, db, redis, _ = world
    r0 = rider_of(actors)
    await ping(c, r0, 12.97, 77.59)
    row = await rider(db, r0["id"])
    assert (row["last_lat"], row["last_lng"]) == (12.97, 77.59)
    assert row["position_at"] == row["last_seen_at"]  # ONE time value for presence and position
    version = int(await redis.hget(POSITION_VERSIONS_KEY, r0["id"]))
    assert version == int(row["last_seen_at"].timestamp() * 1_000_000)  # Redis unchanged: same version rule
    [(lng, lat)] = await redis.geopos(POSITIONS_KEY, r0["id"])
    assert (lat, lng) == pytest.approx((12.97, 77.59), abs=1e-5)


async def test_the_newer_ping_wins(world):
    c, actors, db, *_ = world
    r0 = rider_of(actors)
    await ping(c, r0, 12.97, 77.59)
    first = await rider(db, r0["id"])
    await ping(c, r0, 12.99, 77.61)
    second = await rider(db, r0["id"])
    assert (second["last_lat"], second["last_lng"]) == (12.99, 77.61)
    assert second["position_at"] > first["position_at"]


async def ping_backend_blocked_by(db, holder_pid: int, seconds: float = 10.0) -> int:
    """The pid of the backend running the ping statement while it waits for a lock held by `holder_pid`
    (pg_stat_activity + pg_blocking_pids). Bounded: fails with what the database showed instead."""
    deadline = asyncio.get_running_loop().time() + seconds
    seen: list[Any] = []
    while asyncio.get_running_loop().time() < deadline:
        async with db.connect() as conn:
            rows = (
                await conn.execute(
                    text(
                        "SELECT pid, state, wait_event_type, wait_event, pg_blocking_pids(pid) AS blockers, "
                        "left(query, 60) AS query FROM pg_stat_activity "
                        "WHERE datname = current_database() AND pid <> pg_backend_pid()"
                    )
                )
            ).all()
        seen = rows
        for r in rows:
            if "WITH locked AS" in r.query and r.wait_event_type == "Lock" and holder_pid in r.blockers:
                return r.pid
        await asyncio.sleep(0.02)
    raise AssertionError(
        f"no ping backend waiting on a lock held by pid {holder_pid} within {seconds} s; "
        f"pg_stat_activity showed: {[tuple(r) for r in seen]}"
    )


async def test_the_time_is_read_after_the_row_lock(world):
    """Hold the rider's row lock; observe the ping's backend WAITING on it (pg_stat_activity: Lock, blocked by
    the holder); release: the stored time must be AFTER the release."""
    c, actors, db, *_ = world
    r0 = rider_of(actors)
    task: asyncio.Task | None = None
    try:
        async with db.connect() as holder:
            tx = await holder.begin()
            holder_pid = (await holder.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            await holder.execute(text("SELECT 1 FROM riders WHERE id = :id FOR UPDATE"), {"id": r0["id"]})
            task = asyncio.create_task(ping(c, r0, 12.95, 77.55))
            try:
                await ping_backend_blocked_by(db, holder_pid)
                assert not task.done()
                released_after = (await holder.execute(text("SELECT clock_timestamp()"))).scalar_one()
            finally:
                await tx.commit()  # always release the lock, even if the wait was not observed
        await task
    finally:  # never leave the ping request running in the background after a failure
        if task is not None:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    row = await rider(db, r0["id"])
    assert row["position_at"] > released_after and row["last_seen_at"] == row["position_at"]


async def test_concurrent_pings_leave_one_consistent_observation(world):
    c, actors, db, *_ = world
    r0 = rider_of(actors)
    sent = [(12.9 + i / 1000, 77.5 + i / 1000) for i in range(20)]
    await asyncio.gather(*(ping(c, r0, lat, lng) for lat, lng in sent))
    row = await rider(db, r0["id"])
    assert (row["last_lat"], row["last_lng"]) in sent  # a real pair, never a mix of two pings
    assert row["position_at"] == row["last_seen_at"]


async def test_a_clock_step_back_keeps_the_previous_observation_whole(world):
    c, actors, db, *_ = world
    r0 = rider_of(actors)
    future = datetime(2099, 1, 1, tzinfo=UTC)
    await sql(
        db,
        "UPDATE riders SET last_lat = 1.0, last_lng = 2.0, position_at = :t, last_seen_at = :t "
        "WHERE id = :id",
        t=future,
        id=r0["id"],
    )
    await ping(c, r0, 12.97, 77.59)  # "now" is before the stored time, as after a clock step back
    row = await rider(db, r0["id"])
    assert (row["last_lat"], row["last_lng"], row["position_at"]) == (1.0, 2.0, future)


async def test_a_legacy_rider_behind_the_clock_gets_no_position_and_keeps_last_seen(world):
    """After migration 0007 an existing rider has last_seen_at but no position. If the clock is behind that
    last_seen_at, the first ping must not store a position stamped earlier than last_seen_at, nor re-stamp
    anything: all three position fields stay NULL and last_seen_at is unchanged."""
    c, actors, db, *_ = world
    r0 = rider_of(actors)
    future = datetime(2099, 1, 1, tzinfo=UTC)
    await sql(
        db,
        "UPDATE riders SET last_lat = NULL, last_lng = NULL, position_at = NULL, last_seen_at = :t "
        "WHERE id = :id",
        t=future,
        id=r0["id"],
    )
    await ping(c, r0, 12.97, 77.59)
    row = await rider(db, r0["id"])
    assert (row["last_lat"], row["last_lng"], row["position_at"]) == (None, None, None)
    assert row["last_seen_at"] == future


async def test_a_legacy_rider_gets_a_position_stamped_with_its_last_seen_time(world):
    """The normal post-migration case: last_seen_at in the past, no position. The first ping stores all three
    fields, with position_at equal to the new last_seen_at."""
    c, actors, db, *_ = world
    r0 = rider_of(actors)
    past = datetime.now(UTC) - timedelta(minutes=10)
    await sql(
        db,
        "UPDATE riders SET last_lat = NULL, last_lng = NULL, position_at = NULL, last_seen_at = :t "
        "WHERE id = :id",
        t=past,
        id=r0["id"],
    )
    await ping(c, r0, 12.97, 77.59)
    row = await rider(db, r0["id"])
    assert (row["last_lat"], row["last_lng"]) == (12.97, 77.59)
    assert row["position_at"] == row["last_seen_at"] > past


async def test_a_never_seen_rider_gets_its_first_position(world):
    c, actors, db, *_ = world
    r0 = rider_of(actors)
    await sql(
        db,
        "UPDATE riders SET last_lat = NULL, last_lng = NULL, position_at = NULL, last_seen_at = NULL "
        "WHERE id = :id",
        id=r0["id"],
    )
    await ping(c, r0, 12.97, 77.59)
    row = await rider(db, r0["id"])
    assert (row["last_lat"], row["last_lng"]) == (12.97, 77.59)
    assert row["position_at"] is not None and row["position_at"] == row["last_seen_at"]


FIXED_NOW_SQL = ping_sql("CAST(:fixed_now AS timestamptz)")  # the SAME statement; only the time differs


async def run_ping_at(db, rider_id: str, fixed_now: datetime, lat: float, lng: float) -> None:
    async with db.begin() as conn:
        await conn.execute(
            text(FIXED_NOW_SQL), {"id": rider_id, "lat": lat, "lng": lng, "fixed_now": fixed_now}
        )


async def test_shared_sql_rule_an_equal_time_never_replaces_an_observation(world):
    """DETERMINISTIC test of the shared SQL rule (ping_sql with a fixed time instead of clock_timestamp()).
    It shows what the rule does when the time equals the stored last_seen_at; it is NOT a reproduction of a
    naturally occurring clock collision in production. Same rule as Redis: equal is refused."""
    _, actors, db, *_ = world
    r0 = rider_of(actors)
    stamp = datetime(2026, 12, 25, 18, 0, 0, 123456, tzinfo=UTC)
    await sql(
        db,
        "UPDATE riders SET last_lat = 1.0, last_lng = 2.0, position_at = :t, last_seen_at = :t "
        "WHERE id = :id",
        t=stamp,
        id=r0["id"],
    )
    await run_ping_at(db, r0["id"], stamp, 12.97, 77.59)  # exactly the stored time
    row = await rider(db, r0["id"])
    assert (row["last_lat"], row["last_lng"], row["position_at"], row["last_seen_at"]) == (
        1.0,
        2.0,
        stamp,
        stamp,
    )

    legacy = rider_of(actors, 1)  # a rider without a position yet (as after migration 0007), equal time
    await sql(
        db,
        "UPDATE riders SET last_lat = NULL, last_lng = NULL, position_at = NULL, last_seen_at = :t "
        "WHERE id = :id",
        t=stamp,
        id=legacy["id"],
    )
    await run_ping_at(db, legacy["id"], stamp, 12.97, 77.59)
    row = await rider(db, legacy["id"])
    assert (row["last_lat"], row["last_lng"], row["position_at"], row["last_seen_at"]) == (
        None,
        None,
        None,
        stamp,
    )

    later = stamp + timedelta(microseconds=1)  # one microsecond later: accepted, as one observation
    await run_ping_at(db, r0["id"], later, 12.97, 77.59)
    row = await rider(db, r0["id"])
    assert (row["last_lat"], row["last_lng"], row["position_at"], row["last_seen_at"]) == (
        12.97,
        77.59,
        later,
        later,
    )


async def redis_position(redis, rider_id: str) -> tuple[tuple[float, float] | None, int | None]:
    [pos] = await redis.geopos(POSITIONS_KEY, rider_id)
    version = await redis.hget(POSITION_VERSIONS_KEY, rider_id)
    return (None if pos is None else (pos[1], pos[0])), (None if version is None else int(version))


async def empty_redis_positions(redis) -> None:
    await redis.delete(POSITIONS_KEY, POSITION_VERSIONS_KEY)  # as after a Redis restart that lost its data


async def test_a_refused_ping_never_puts_its_coordinates_in_redis(world, capfd):
    """Legacy rider, clock behind its last_seen_at, Redis empty: Postgres refuses the position, so Redis must
    not get the request's coordinates (it gets nothing: there is no stored position to copy, and no Redis
    write is even attempted - an attempt with NULLs would log a false 'Redis unavailable' warning)."""
    c, actors, db, redis, _ = world
    r0 = rider_of(actors)
    future = datetime(2099, 1, 1, tzinfo=UTC)
    await sql(
        db,
        "UPDATE riders SET last_lat = NULL, last_lng = NULL, position_at = NULL, last_seen_at = :t "
        "WHERE id = :id",
        t=future,
        id=r0["id"],
    )
    await empty_redis_positions(redis)
    capfd.readouterr()
    await ping(c, r0, 12.97, 77.59)
    row = await rider(db, r0["id"])
    assert (row["last_lat"], row["last_lng"], row["position_at"], row["last_seen_at"]) == (
        None,
        None,
        None,
        future,
    )
    assert await redis_position(redis, r0["id"]) == (None, None)
    out, err = capfd.readouterr()
    assert "rider_position_not_saved" not in out + err


async def test_a_refused_ping_rebuilds_redis_from_postgres_not_from_the_request(world):
    """Existing Postgres position, clock behind it, Redis empty: Redis is restored with the STORED
    coordinates and version, never the refused ones."""
    c, actors, db, redis, _ = world
    r0 = rider_of(actors)
    future = datetime(2099, 1, 1, tzinfo=UTC)
    await sql(
        db,
        "UPDATE riders SET last_lat = 12.91, last_lng = 77.51, position_at = :t, last_seen_at = :t "
        "WHERE id = :id",
        t=future,
        id=r0["id"],
    )
    await empty_redis_positions(redis)
    await ping(c, r0, 12.97, 77.59)
    row = await rider(db, r0["id"])
    assert (row["last_lat"], row["last_lng"], row["position_at"]) == (12.91, 77.51, future)
    (lat, lng), version = await redis_position(redis, r0["id"])
    assert (lat, lng) == pytest.approx((12.91, 77.51), abs=1e-5)
    assert version == micros(row["position_at"])  # the stored position's own time


async def test_shared_sql_rule_an_equal_time_ping_restores_redis_from_postgres(world, monkeypatch):
    """DETERMINISTIC test through record_ping() with the shared SQL template and a FIXED time equal to the
    stored last_seen_at (not a naturally occurring clock collision): Postgres refuses the new position, and
    an empty Redis is restored with the OLD Postgres coordinates, not the incoming ones."""
    _, actors, db, redis, _ = world
    r0 = rider_of(actors)
    stamp = datetime(2026, 12, 25, 18, 0, 0, 123456, tzinfo=UTC)
    await sql(
        db,
        "UPDATE riders SET last_lat = 12.91, last_lng = 77.51, position_at = :t, last_seen_at = :t "
        "WHERE id = :id",
        t=stamp,
        id=r0["id"],
    )
    await empty_redis_positions(redis)
    monkeypatch.setattr(presence, "_PING_SQL", ping_sql(f"'{stamp.isoformat()}'::timestamptz"))
    await presence.record_ping(db, redis, uuid.UUID(r0["id"]), 12.97, 77.59)
    row = await rider(db, r0["id"])
    assert (row["last_lat"], row["last_lng"], row["position_at"], row["last_seen_at"]) == (
        12.91,
        77.51,
        stamp,
        stamp,
    )
    (lat, lng), version = await redis_position(redis, r0["id"])
    assert (lat, lng) == pytest.approx((12.91, 77.51), abs=1e-5)
    assert version == micros(row["position_at"])  # the stored position's own time


async def test_an_accepted_ping_still_puts_the_new_position_in_redis(world):
    c, actors, db, redis, _ = world
    r0 = rider_of(actors)
    await empty_redis_positions(redis)
    await ping(c, r0, 12.97, 77.59)
    row = await rider(db, r0["id"])
    (lat, lng), version = await redis_position(redis, r0["id"])
    assert (lat, lng) == pytest.approx((12.97, 77.59), abs=1e-5)
    assert version == micros(row["position_at"])


def micros(t: datetime) -> int:
    """The Redis version convention of this and the previous release: integer microseconds since the epoch."""
    return (t - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)  # exact, no float rounding


async def test_two_accepted_pings_give_strictly_increasing_redis_versions(world):
    c, actors, db, redis, _ = world
    r0 = rider_of(actors)
    await empty_redis_positions(redis)
    await ping(c, r0, 12.97, 77.59)
    first_row = await rider(db, r0["id"])
    _, first = await redis_position(redis, r0["id"])
    await ping(c, r0, 12.98, 77.60)
    second_row = await rider(db, r0["id"])
    (lat, lng), second = await redis_position(redis, r0["id"])
    assert (first, second) == (micros(first_row["position_at"]), micros(second_row["position_at"]))
    assert second > first
    assert (lat, lng) == pytest.approx((12.98, 77.60), abs=1e-5)


ROLLBACK_POSITION_AT = datetime(2026, 12, 25, 18, 0, 0, 123456, tzinfo=UTC)
ROLLBACK_LAST_SEEN = datetime(2099, 1, 1, tzinfo=UTC)  # moved on alone by the previous release's pings


async def rollback_shaped_rider(db, rider_id: str) -> None:
    """A stored position, then pings of the PREVIOUS release (after a rollback) moved last_seen_at without
    the position: position_at < last_seen_at. last_seen_at is far ahead, so the next ping is refused."""
    await sql(
        db,
        "UPDATE riders SET last_lat = 12.91, last_lng = 77.51, position_at = :p, last_seen_at = :s "
        "WHERE id = :id",
        p=ROLLBACK_POSITION_AT,
        s=ROLLBACK_LAST_SEEN,
        id=rider_id,
    )


async def test_after_a_rollback_redis_is_rebuilt_with_the_positions_own_version(world):
    """Rollback-shaped row, Redis empty: the refused ping restores the STORED position, labelled with
    position_at's version - not last_seen_at's, which would claim the old position is decades newer."""
    c, actors, db, redis, _ = world
    r0 = rider_of(actors)
    await rollback_shaped_rider(db, r0["id"])
    await empty_redis_positions(redis)
    await ping(c, r0, 12.97, 77.59)
    row = await rider(db, r0["id"])
    assert (row["last_lat"], row["last_lng"], row["position_at"], row["last_seen_at"]) == (
        12.91,
        77.51,
        ROLLBACK_POSITION_AT,
        ROLLBACK_LAST_SEEN,
    )
    (lat, lng), version = await redis_position(redis, r0["id"])
    assert (lat, lng) == pytest.approx((12.91, 77.51), abs=1e-5)
    assert version == micros(ROLLBACK_POSITION_AT) != micros(ROLLBACK_LAST_SEEN)


async def test_after_a_rollback_a_newer_position_from_the_previous_release_is_kept_in_redis(world):
    """The previous release wrote Redis with request coordinates and a last_seen_at version. That position is
    newer than the one Postgres stores, so the new release's refused ping must not overwrite it."""
    c, actors, db, redis, _ = world
    r0 = rider_of(actors)
    await rollback_shaped_rider(db, r0["id"])
    await empty_redis_positions(redis)
    old_release_version = micros(ROLLBACK_LAST_SEEN)  # exactly how 68a9f3e versions a position
    assert await presence.save_position(redis, uuid.UUID(r0["id"]), 12.95, 77.55, old_release_version)
    await ping(c, r0, 12.97, 77.59)
    (lat, lng), version = await redis_position(redis, r0["id"])
    assert (lat, lng) == pytest.approx((12.95, 77.55), abs=1e-5) and version == old_release_version


async def test_a_new_ping_wins_over_a_previous_release_version(world):
    """Redeploy: Redis holds a version the previous release wrote (last_seen_at microseconds, a second ago).
    The new release's accepted ping has a later time, so its version is strictly greater and wins."""
    c, actors, db, redis, _ = world
    r0 = rider_of(actors)
    await empty_redis_positions(redis)
    a_second_ago = datetime.now(UTC) - timedelta(seconds=1)
    await sql(db, "UPDATE riders SET last_seen_at = :t WHERE id = :id", t=a_second_ago, id=r0["id"])
    assert await presence.save_position(redis, uuid.UUID(r0["id"]), 12.95, 77.55, micros(a_second_ago))
    await ping(c, r0, 12.97, 77.59)
    row = await rider(db, r0["id"])
    (lat, lng), version = await redis_position(redis, r0["id"])
    assert (lat, lng) == pytest.approx((12.97, 77.59), abs=1e-5)
    assert version == micros(row["position_at"]) > micros(a_second_ago)


async def test_the_database_and_python_agree_on_the_microsecond_version(world):
    """The SQL version expression is the exact integer microsecond count (no float rounding), the same
    representation as the previous release, and survives the Redis/Lua round trip unchanged."""
    _, actors, db, redis, _ = world
    stamp = datetime(2026, 12, 25, 18, 0, 0, 999999, tzinfo=UTC)
    async with db.connect() as conn:
        sql_version = (
            await conn.execute(
                text("SELECT (extract(epoch FROM CAST(:t AS timestamptz)) * 1000000)::bigint"), {"t": stamp}
            )
        ).scalar_one()
    assert sql_version == micros(stamp) == 1_798_221_600_999_999
    r0 = rider_of(actors)
    await empty_redis_positions(redis)
    assert await presence.save_position(redis, uuid.UUID(r0["id"]), 12.9, 77.5, sql_version)
    assert not await presence.save_position(redis, uuid.UUID(r0["id"]), 13.0, 78.0, sql_version)  # equal
    assert await presence.save_position(redis, uuid.UUID(r0["id"]), 13.0, 78.0, sql_version + 1)  # 1 µs later
    assert int(await redis.hget(POSITION_VERSIONS_KEY, r0["id"])) == sql_version + 1


def test_production_uses_the_shared_template_with_clock_timestamp():
    assert ping_sql("clock_timestamp()") == presence._PING_SQL
    assert presence._PING_SQL.count("r.last_seen_at IS NULL OR t.now > r.last_seen_at") == 3
    assert "position_at IS NULL" not in presence._PING_SQL and ">=" not in presence._PING_SQL


@pytest.mark.parametrize(
    "body", [{"lat": float("nan"), "lng": 77.0}, {"lat": 12.9, "lng": float("inf")}, {"lat": 91, "lng": 0}]
)
async def test_invalid_ping_coordinates_are_rejected_and_nothing_is_stored(world, body):
    c, actors, db, *_ = world
    r0 = rider_of(actors)
    resp = await c.post(
        f"/api/riders/{r0['id']}/location",
        content=json.dumps(body),  # json.dumps writes NaN / Infinity, as a careless client might
        headers={**auth(r0["token"]), "Content-Type": "application/json"},
    )
    assert resp.status_code == 422, resp.text
    row = await rider(db, r0["id"])
    assert (row["last_lat"], row["last_lng"], row["position_at"]) == (None, None, None)


@pytest.mark.parametrize(
    "assignment",
    [
        "last_lat = 1.0",  # coordinates without a time
        "position_at = clock_timestamp()",  # a time without coordinates
        "last_lat = 95.0, last_lng = 1.0, position_at = clock_timestamp()",  # out of range
        "last_lat = 'NaN', last_lng = 1.0, position_at = clock_timestamp()",  # NaN
    ],
)
async def test_the_database_refuses_a_broken_observation(world, assignment):
    _, actors, db, *_ = world
    with pytest.raises(DBAPIError):
        await sql(db, f"UPDATE riders SET {assignment} WHERE id = :id", id=rider_of(actors)["id"])  # noqa: S608


def test_migration_0007_downgrades_and_upgrades_cleanly():
    env = {"DATABASE_URL": TEST_DATABASE_URL}

    def alembic(*args: str) -> None:
        import os

        subprocess.run(  # noqa: S603
            [sys.executable, "-m", "alembic", *args],
            check=True,
            capture_output=True,
            env={**os.environ, **env},
        )

    async def columns() -> set[str]:
        from sqlalchemy.ext.asyncio import create_async_engine

        engine = create_async_engine(TEST_DATABASE_URL)
        try:
            async with engine.connect() as conn:
                rows = await conn.execute(
                    text("SELECT column_name FROM information_schema.columns WHERE table_name = 'riders'")
                )
                return {r[0] for r in rows}
        finally:
            await engine.dispose()

    try:
        alembic("downgrade", "0006_dispatch")
        assert not {"last_lat", "last_lng", "position_at"} & asyncio.run(columns())
    finally:
        alembic("upgrade", "head")
    assert {"last_lat", "last_lng", "position_at"} <= asyncio.run(columns())


# ---------- GET /api/orders/{id}/eta ----------


async def assigned_ready(c, actors, db, ctx, metres_north: float = 600) -> tuple[uuid.UUID, dict]:
    """READY order assigned to rider 0, whose last ping is `metres_north` of the restaurant."""
    r0 = rider_of(actors)
    await ping(c, r0, NEAR["lat"] + metres_north / 111_195.0, NEAR["lng"])
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    [offer] = await offers(db, order_id)
    resp = await c.post(f"/api/riders/{r0['id']}/offers/{offer['id']}/accept", headers=auth(r0["token"]))
    assert resp.status_code == 200, resp.text
    return order_id, r0


async def get_eta(c, order_id, token: str, expect: int = 200) -> dict:
    resp = await c.get(f"/api/orders/{order_id}/eta", headers=auth(token))
    assert resp.status_code == expect, resp.text
    return resp.json()


def numbers(body: Any) -> list[float]:
    if isinstance(body, dict):
        return [n for value in body.values() for n in numbers(value)]
    if isinstance(body, list):
        return [n for value in body for n in numbers(value)]
    return [body] if isinstance(body, (int, float)) and not isinstance(body, bool) else []


def coordinate_free(body: Any) -> None:
    if isinstance(body, dict):
        assert not COORD_KEYS & set(body), body
        for value in body.values():
            coordinate_free(value)
    elif isinstance(body, list):
        for value in body:
            coordinate_free(value)


async def test_every_party_gets_the_same_coordinate_free_estimate_and_outsiders_get_404(world):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx)
    bodies = [
        await get_eta(c, order_id, token)
        for token in (actors["customers"][0]["token"], actors["restaurants"][0]["token"], r0["token"], ADMIN)
    ]
    for body in bodies:
        coordinate_free(body)
        assert body["kind"] == "estimate" and body["order_status"] == "READY"
        assert [x["leg"] for x in body["legs"]] == ["rider_to_restaurant", "restaurant_to_customer"]
        assert body["assumptions"] == {
            "speed_kmh": 20.0,
            "road_factor": 1.3,
            "position_max_age_seconds": 60.0,
            "traffic": "not considered",
        }
        assert "not a guaranteed delivery time" in body["note"]
        rider_row = await rider(db, r0["id"])
        coordinates = {NEAR["lat"], NEAR["lng"], 12.98, 77.6, rider_row["last_lat"], rider_row["last_lng"]}
        assert not coordinates & set(numbers(body))  # no coordinate under any other name either
    await get_eta(c, order_id, rider_of(actors, 1)["token"], expect=404)  # another rider
    stranger = (await c.post("/api/eval/actors", json={"customers": 1, "near": NEAR})).json()["customers"][0]
    await get_eta(c, order_id, stranger["token"], expect=404)
    await get_eta(c, uuid.uuid4(), ADMIN, expect=404)
    assert (await c.get(f"/api/orders/{order_id}/eta")).status_code == 401


async def test_a_new_ping_changes_the_estimate_on_the_next_request(world):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx, metres_north=3000)
    far = await get_eta(c, order_id, ADMIN)
    await ping(c, r0, NEAR["lat"] + 100 / 111_195.0, NEAR["lng"])  # rider is now near the restaurant
    near = await get_eta(c, order_id, ADMIN)
    assert near["legs"][0]["straight_line_m"] < far["legs"][0]["straight_line_m"]
    assert near["remaining_seconds"] < far["remaining_seconds"]
    assert near["rider_position_at"] > far["rider_position_at"]


async def test_picked_up_and_delivered_through_the_api(world):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx)
    for status in ("PICKED_UP",):
        resp = await c.post(
            f"/api/orders/{order_id}/status", json={"status": status}, headers=auth(r0["token"])
        )
        assert resp.status_code == 200, resp.text
    body = await get_eta(c, order_id, ADMIN)
    assert (body["kind"], [x["leg"] for x in body["legs"]]) == ("estimate", ["rider_to_customer"])
    await sql(
        db,
        "UPDATE riders SET position_at = position_at - interval '61 seconds', "
        "last_seen_at = last_seen_at - interval '61 seconds' WHERE id = :id",
        id=r0["id"],
    )
    assert (await get_eta(c, order_id, ADMIN))["reason"] == "rider_position_unavailable"
    resp = await c.post(
        f"/api/orders/{order_id}/status", json={"status": "DELIVERED"}, headers=auth(r0["token"])
    )
    assert resp.status_code == 200, resp.text
    body = await get_eta(c, order_id, ADMIN)
    assert (body["kind"], body["reason"]) == ("none", "delivered") and body["finished_at"] is not None


async def place_order(c, actors) -> uuid.UUID:
    resp = await c.post(
        "/api/orders",
        json={
            "restaurant_id": actors["restaurants"][0]["id"],
            "items": ITEMS,
            "delivery": {"lat": 12.98, "lng": 77.6},
        },
        headers={**auth(actors["customers"][0]["token"]), "Idempotency-Key": str(uuid.uuid4())},
    )
    assert resp.status_code == 201, resp.text
    return uuid.UUID(resp.json()["id"])


async def history(db, actors, prep_seconds: list[float], *, newest: datetime | None = None) -> None:
    """Other orders of the same restaurant that reached READY, newest first, one minute apart."""
    newest = newest or datetime.now(UTC) - timedelta(hours=1)
    for i, seconds in enumerate(prep_seconds):
        ready_at = newest - timedelta(minutes=i)
        await sql(
            db,
            "INSERT INTO orders (customer_id, restaurant_id, status, total, payment_status, "
            "delivery_lat, delivery_lng, accepted_at, ready_at, delivered_at) "
            "VALUES (:c, :r, 'DELIVERED', 80, 'PAID', 12.98, 77.6, :a, :t, :t)",
            c=actors["customers"][0]["id"],
            r=actors["restaurants"][0]["id"],
            a=ready_at - timedelta(seconds=seconds),
            t=ready_at,
        )


async def accept(c, actors, db, order_id) -> None:
    await sql(db, "UPDATE orders SET payment_status = 'PAID' WHERE id = :id", id=order_id)
    resp = await c.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers=auth(actors["restaurants"][0]["token"]),
    )
    assert resp.status_code == 200, resp.text


async def test_prep_history_needs_five_valid_samples_of_other_orders(world):
    c, actors, db, *_ = world
    order_id = await place_order(c, actors)
    await accept(c, actors, db, order_id)
    await history(db, actors, [600, 700, 800, 900])  # only four
    await history(db, actors, [-60], newest=datetime.now(UTC) - timedelta(minutes=5))  # ready before accepted
    await sql(
        db, "UPDATE orders SET ready_at = accepted_at + interval '5 seconds' WHERE id = :id", id=order_id
    )
    body = await get_eta(c, order_id, ADMIN)  # the order's own (artificial) ready_at must not count either
    assert (body["prep"]["basis"], body["prep"]["samples"], body["prep"]["seconds"]) == (
        "restaurant_default",
        4,
        900,
    )
    await history(db, actors, [1000], newest=datetime.now(UTC) - timedelta(hours=2))
    body = await get_eta(c, order_id, ADMIN)
    assert (body["prep"]["basis"], body["prep"]["samples"], body["prep"]["seconds"]) == (
        "restaurant_history",
        5,
        800,
    )


async def test_prep_history_uses_only_the_newest_twenty(world):
    c, actors, db, *_ = world
    order_id = await place_order(c, actors)
    await accept(c, actors, db, order_id)
    await history(db, actors, [300] * 20)  # the newest twenty
    await history(db, actors, [5000] * 10, newest=datetime.now(UTC) - timedelta(days=2))  # older
    body = await get_eta(c, order_id, ADMIN)
    assert (body["prep"]["samples"], body["prep"]["seconds"]) == (20, 300)


async def test_placed_and_unassigned_states_through_the_api(world):
    c, actors, db, *_ = world
    order_id = await place_order(c, actors)
    body = await get_eta(c, order_id, actors["customers"][0]["token"])
    assert (body["kind"], body["reason"], body["legs"]) == ("none", "awaiting_payment", [])
    ready = await ready_order(c, actors, db)
    body = await get_eta(c, ready, actors["customers"][0]["token"])
    assert (body["kind"], body["reason"]) == ("earliest", "rider_not_assigned")
    assert "optimistic lower bound" in body["note"]


# ---------- SSE eta frames ----------


def eta_source(db, order_id, who: Principal, settings):
    return lambda: order_eta(db, order_id, who, settings)


def start_stream(db, the_hub, order_id, who, *, eta: bool = True, **overrides):
    settings = tracking_settings(**overrides)
    source = eta_source(db, order_id, who, settings) if eta else None
    return Collector(event_stream(db, the_hub, settings, order_id, who, 0, eta=source))


async def frames_until_quiet(col: Collector, quiet: float = 0.6) -> list[dict]:
    out = []
    while True:
        try:
            frame = await col.next(within=quiet)
        except TimeoutError:
            return out
        if frame is None:
            return out
        out.append(frame)


async def frames_for(col: Collector, seconds: float) -> list[dict]:
    """Every frame that arrives within `seconds` (for streams that never go quiet: heartbeats)."""
    out: list[dict] = []
    deadline = asyncio.get_running_loop().time() + seconds
    while (left := deadline - asyncio.get_running_loop().time()) > 0:
        try:
            frame = await col.next(within=left)
        except TimeoutError:
            break
        if frame is None:
            break
        out.append(frame)
    return out


async def through_next_eta(col: Collector, within: float = 10) -> list[dict]:
    """Frames up to and including the next `eta` frame (an upper bound, not a sleep)."""
    out: list[dict] = []
    async with asyncio.timeout(within):
        while (frame := await col.next(within=within)) is not None:
            out.append(frame)
            if frame.get("event") == "eta":
                return out
    raise AssertionError(f"the stream ended without an eta frame: {out}")


async def test_an_eta_frame_follows_the_replay_and_has_no_id(world, hub):
    c, actors, db, *_ = world
    order_id = await ready_order(c, actors, db)
    col = start_stream(db, hub, order_id, customer_of(actors))
    try:
        frames = await frames_until_quiet(col)
    finally:
        await col.close()
    assert [f.get("id") for f in frames] == [None, "1", "2", "3", None]
    eta = frames[-1]
    assert eta["event"] == "eta" and "id" not in eta
    assert (eta["data"]["kind"], eta["data"]["order_id"]) == ("earliest", str(order_id))
    coordinate_free(eta["data"])
    async with db.connect() as conn:
        types = (
            await conn.execute(text("SELECT type FROM order_events WHERE order_id = :id"), {"id": order_id})
        ).all()
    assert "ETA" not in {t[0] for t in types} and len(types) == 3  # nothing was stored


async def test_the_event_frames_are_identical_with_and_without_eta(world, hub):
    c, actors, db, *_ = world
    order_id = await ready_order(c, actors, db)
    with_eta, without = (
        start_stream(db, hub, order_id, customer_of(actors)),
        start_stream(db, hub, order_id, customer_of(actors), eta=False),
    )
    try:
        a, b = await frames_until_quiet(with_eta), await frames_until_quiet(without)
    finally:
        await with_eta.close()
        await without.close()
    assert [f for f in a if f.get("event") != "eta"] == b


async def test_assignment_and_pickup_send_new_eta_frames(world, hub):
    c, actors, db, _, ctx = world
    r0 = rider_of(actors)
    await ping(c, r0, NEAR["lat"] + 600 / 111_195.0, NEAR["lng"])
    order_id = await ready_order(c, actors, db)
    col = start_stream(db, hub, order_id, customer_of(actors))
    try:
        first = await frames_until_quiet(col)
        assert first[-1]["data"]["kind"] == "earliest"
        await run_jobs(ctx)  # offer -> OFFER_CREATED event
        [offer] = await offers(db, order_id)
        resp = await c.post(f"/api/riders/{r0['id']}/offers/{offer['id']}/accept", headers=auth(r0["token"]))
        assert resp.status_code == 200
        after_assign = await frames_until_quiet(col)
        etas = [f["data"] for f in after_assign if f.get("event") == "eta"]
        assert etas and etas[-1]["kind"] == "estimate"
        assert [x["leg"] for x in etas[-1]["legs"]] == ["rider_to_restaurant", "restaurant_to_customer"]
        resp = await c.post(
            f"/api/orders/{order_id}/status", json={"status": "PICKED_UP"}, headers=auth(r0["token"])
        )
        assert resp.status_code == 200
        after_pickup = await frames_until_quiet(col)
        assert [f.get("event") for f in after_pickup] == [None, "eta"]  # the event, then its ETA
        assert [x["leg"] for x in after_pickup[-1]["data"]["legs"]] == ["rider_to_customer"]
    finally:
        await col.close()


async def test_heartbeats_send_an_eta_only_when_it_moved(world, hub):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx, metres_north=600)
    col = start_stream(db, hub, order_id, customer_of(actors), tracking_heartbeat_seconds=0.2)
    try:
        replay = await through_next_eta(col)
        await ping(c, r0, NEAR["lat"] + 600 / 111_195.0, NEAR["lng"])  # same place, newer ping
        quiet = await frames_for(col, 1.0)
        assert quiet and all(f == {"comment": "ping"} for f in quiet)  # heartbeats only: no duplicate ETA
        await ping(c, r0, NEAR["lat"] + 9000 / 111_195.0, NEAR["lng"])  # 9 km away: minutes later
        moved = await through_next_eta(col)  # the next heartbeat tick carries it
        assert all(f == {"comment": "ping"} for f in moved[:-1]) and "id" not in moved[-1]
        assert moved[-1]["data"]["remaining_seconds"] > replay[-1]["data"]["remaining_seconds"] + 600
    finally:
        await col.close()


async def test_no_eta_frame_once_the_order_has_finished(world, hub):
    c, actors, db, _, ctx = world
    order_id, r0 = await assigned_ready(c, actors, db, ctx)
    col = start_stream(db, hub, order_id, customer_of(actors))
    try:
        await frames_until_quiet(col)
        for status in ("PICKED_UP", "DELIVERED"):
            resp = await c.post(
                f"/api/orders/{order_id}/status", json={"status": status}, headers=auth(r0["token"])
            )
            assert resp.status_code == 200
        rest = await col.rest()
    finally:
        await col.close()
    assert rest[-1] == {"event": "end", "data": {"status": "DELIVERED"}}
    after_delivery = rest[[f.get("data", {}).get("data", {}).get("to") for f in rest].index("DELIVERED") :]
    assert [f.get("event") for f in after_delivery] == [None, "end"]  # DELIVERED event, then end: no ETA


async def test_a_finished_order_replays_without_any_eta_frame(world, hub):
    c, actors, db, *_ = world
    order_id = await place_order(c, actors)
    resp = await c.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED"},
        headers=auth(actors["customers"][0]["token"]),
    )
    assert resp.status_code == 200
    col = start_stream(db, hub, order_id, customer_of(actors))
    try:
        frames = await col.rest()
    finally:
        await col.close()
    assert "eta" not in [f.get("event") for f in frames] and frames[-1]["event"] == "end"


async def test_an_eta_failure_skips_the_frame_not_the_stream(world, hub, capfd):
    c, actors, db, *_ = world
    order_id = await place_order(c, actors)

    async def broken():
        raise RuntimeError("SECRET-ETA-DETAIL")

    settings = tracking_settings()
    col = Collector(event_stream(db, hub, settings, order_id, customer_of(actors), 0, eta=broken))
    try:
        assert [f.get("id") for f in await frames_until_quiet(col)] == [None, "1"]
        resp = await c.post(
            f"/api/orders/{order_id}/status",
            json={"status": "CANCELLED"},
            headers=auth(actors["customers"][0]["token"]),
        )
        assert resp.status_code == 200
        rest = await col.rest()
    finally:
        await col.close()
    assert [f.get("id") for f in rest] == ["2", None] and rest[-1]["event"] == "end"
    out, err = capfd.readouterr()
    assert '"tracking_eta_failed"' in out + err and "SECRET-ETA-DETAIL" not in out + err


async def test_include_must_name_known_frames(world):
    c, actors, db, *_ = world
    order_id = await place_order(c, actors)
    token = actors["customers"][0]["token"]
    resp = await c.get(f"/api/orders/{order_id}/track?include=eta,secrets", headers=auth(token))
    assert resp.status_code == 400 and resp.json()["error"]["code"] == "INVALID_INCLUDE"


async def test_include_eta_over_real_http(world, spawn_api):
    c, actors, db, *_ = world
    order_id = await ready_order(c, actors, db)
    _, base = await spawn_api()
    url = f"{base}/api/orders/{order_id}/track?include=eta"
    async with (
        httpx.AsyncClient(timeout=httpx.Timeout(10, read=None)) as h,
        h.stream("GET", url, headers=auth(actors["customers"][0]["token"])) as r,
    ):
        assert r.status_code == 200
        raw, frames = "", []
        async with asyncio.timeout(10):
            async for chunk in r.aiter_text():
                raw += chunk
                frames = [f for f in raw.split("\n\n") if f]
                if len(frames) >= 5:
                    break
    assert frames[4].startswith("event: eta\ndata: ") and "\nid:" not in "\n" + frames[4]
    body = json.loads(frames[4].split("data: ", 1)[1])
    assert body["kind"] == "earliest"


async def test_an_eta_that_already_sees_the_order_finished_is_never_sent(world, hub):
    """Race: the ETA read sees DELIVERED before the stream has read that event. No frame may go out."""
    c, actors, db, *_ = world
    order_id = await ready_order(c, actors, db)
    settings = tracking_settings()
    real = eta_source(db, order_id, customer_of(actors), settings)

    async def already_finished():
        eta, out = await real()
        finished = dataclasses.replace(eta, order_status="DELIVERED", kind="none", reason="delivered")
        return finished, out.model_copy(update={"order_status": "DELIVERED", "kind": "none"})

    col = Collector(event_stream(db, hub, settings, order_id, customer_of(actors), 0, eta=already_finished))
    try:
        frames = await frames_until_quiet(col)
    finally:
        await col.close()
    assert [f.get("id") for f in frames] == [None, "1", "2", "3"]  # the replay, and no eta frame
