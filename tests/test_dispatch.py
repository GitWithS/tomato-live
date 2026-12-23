"""Automatic dispatch on REAL Postgres and Redis: nearest eligible rider, capacity, timeouts, races."""

import asyncio
import uuid

import pytest
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app.dispatch.service import dispatch_order, enqueue_dispatch, expire_offer
from app.jobs.worker import HANDLERS, JobContext, Worker, load_handlers
from app.main import create_app
from app.riders.presence import POSITIONS_KEY
from tests.conftest import client_for, make_settings

load_handlers()  # register dispatch_order, offer_timeout, presence_sweep

NEAR = {"lat": 12.9716, "lng": 77.5946}
SETTINGS = make_settings(eval_enabled=True)
ITEMS = [{"name": "Idli", "qty": 2, "unit_price": 40.00}]


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
async def world(db, redis_client):
    """One restaurant exactly at NEAR, one customer, five riders (capacity 1) with no position yet."""
    async for c in client_for(create_app(SETTINGS)):
        actors = (
            await c.post(
                "/api/eval/actors",
                json={"riders": 5, "restaurants": 1, "customers": 1, "near": NEAR, "rider_capacity": 1},
            )
        ).json()
        async with db.begin() as conn:
            await conn.execute(
                text("UPDATE restaurants SET lat = :lat, lng = :lng"),
                {"lat": NEAR["lat"], "lng": NEAR["lng"]},
            )
        await redis_client.delete(POSITIONS_KEY)  # each test places its riders explicitly
        ctx = JobContext(engine=db, redis=redis_client, settings=SETTINGS)
        yield c, actors, db, redis_client, ctx


async def place(redis: Redis, rider_id: str, metres_north: float) -> None:
    await redis.geoadd(POSITIONS_KEY, [NEAR["lng"], NEAR["lat"] + metres_north / 111_320.0, rider_id])


async def ready_order(c, actors, db) -> uuid.UUID:
    """Create an order through the API, mark it paid, then the restaurant accepts it and marks it READY."""
    customer, restaurant = actors["customers"][0], actors["restaurants"][0]
    r = await c.post(
        "/api/orders",
        json={"restaurant_id": restaurant["id"], "items": ITEMS, "delivery": {"lat": 12.98, "lng": 77.60}},
        headers={**auth(customer["token"]), "Idempotency-Key": str(uuid.uuid4())},
    )
    order_id = r.json()["id"]
    async with db.begin() as conn:
        await conn.execute(text("UPDATE orders SET payment_status = 'PAID' WHERE id = :id"), {"id": order_id})
    for status in ("ACCEPTED", "READY"):
        r = await c.post(
            f"/api/orders/{order_id}/status", json={"status": status}, headers=auth(restaurant["token"])
        )
        assert r.status_code == 200, r.text
    return uuid.UUID(order_id)


async def run_jobs(ctx: JobContext) -> None:
    """Run every job that is due right now (jobs scheduled for later are left alone)."""
    worker = Worker(ctx, HANDLERS)
    while await worker.run_once():
        pass


async def offers(db, order_id) -> list[dict]:
    async with db.connect() as conn:
        rows = await conn.execute(
            text(
                "SELECT id, rider_id::text, status, attempt, distance_m, created_at, expires_at "
                "FROM dispatch_offers WHERE order_id = :id ORDER BY created_at"
            ),
            {"id": order_id},
        )
        return [dict(r) for r in rows.mappings()]


async def rider(db, rider_id: str) -> dict:
    async with db.connect() as conn:
        row = await conn.execute(text("SELECT * FROM riders WHERE id = :id"), {"id": rider_id})
        return dict(row.mappings().one())


async def sql(db, statement: str, **params) -> None:
    async with db.begin() as conn:
        await conn.execute(text(statement), params)


async def make_due(db, offer_id) -> None:
    """Jump 31 s ahead for one offer: it has expired and its timeout job is due."""
    await sql(
        db,
        "UPDATE dispatch_offers SET created_at = clock_timestamp() - interval '31 seconds', "
        "expires_at = clock_timestamp() - interval '1 second' WHERE id = :id",
        id=offer_id,
    )
    await sql(db, "UPDATE jobs SET run_at = clock_timestamp() WHERE kind = 'offer_timeout'")


# ---------- READY creates the dispatch job ----------


async def test_ready_creates_exactly_one_dispatch_job(world):
    c, actors, db, _, _ = world
    order_id = await ready_order(c, actors, db)
    async with db.connect() as conn:
        jobs = (await conn.execute(text("SELECT kind, dedupe_key, status FROM jobs"))).all()
    assert jobs == [("dispatch_order", f"dispatch:{order_id}", "queued")]
    async with db.begin() as conn:
        assert await enqueue_dispatch(conn, order_id) is None  # a duplicate trigger adds nothing


async def test_http_request_does_not_dispatch(world):
    """Dispatch runs only in the worker: right after READY there is a job but no offer yet."""
    c, actors, db, redis, _ = world
    await place(redis, actors["riders"][0]["id"], 300)
    order_id = await ready_order(c, actors, db)
    assert await offers(db, order_id) == []


# ---------- choosing the rider ----------


async def test_nearest_eligible_rider_gets_a_30_second_offer(world):
    c, actors, db, redis, ctx = world
    near, mid, far = (r["id"] for r in actors["riders"][:3])
    await place(redis, far, 1500)
    await place(redis, near, 300)
    await place(redis, mid, 800)
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)

    [offer] = await offers(db, order_id)
    assert offer["rider_id"] == near and offer["status"] == "PENDING" and offer["attempt"] == 1
    assert abs(offer["distance_m"] - 300) < 5
    assert (offer["expires_at"] - offer["created_at"]).total_seconds() == pytest.approx(30, abs=0.01)
    assert (await rider(db, near))["reserved"] == 1
    async with db.connect() as conn:
        timeout = (
            await conn.execute(
                text(
                    "SELECT status, extract(epoch FROM run_at - created_at) "
                    "FROM jobs WHERE kind = 'offer_timeout'"
                )
            )
        ).one()
        events = (
            await conn.execute(
                text("SELECT seq, type FROM order_events WHERE order_id = :id ORDER BY seq"), {"id": order_id}
            )
        ).all()
    assert timeout[0] == "queued" and float(timeout[1]) == pytest.approx(30, abs=0.5)
    assert [e.type for e in events][-1] == "OFFER_CREATED"
    assert [e.seq for e in events] == list(range(1, len(events) + 1))  # gap-free event log


async def test_offline_rider_is_skipped_even_before_the_sweeper_runs(world):
    c, actors, db, redis, ctx = world
    silent, ok = actors["riders"][0]["id"], actors["riders"][1]["id"]
    await place(redis, silent, 100)
    await place(redis, ok, 900)
    await sql(
        db,
        "UPDATE riders SET last_seen_at = clock_timestamp() - interval '61 seconds' WHERE id = :id",
        id=silent,
    )
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    [offer] = await offers(db, order_id)
    assert offer["rider_id"] == ok


async def test_rider_at_full_capacity_is_skipped(world):
    c, actors, db, redis, ctx = world
    busy, ok = actors["riders"][0]["id"], actors["riders"][1]["id"]
    await place(redis, busy, 100)
    await place(redis, ok, 900)
    await sql(
        db, "UPDATE riders SET active_load = 1 WHERE id = :id", id=busy
    )  # capacity 1, already carrying one
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    [offer] = await offers(db, order_id)
    assert offer["rider_id"] == ok


async def test_search_widens_to_find_a_farther_rider(world):
    c, actors, db, redis, ctx = world
    await place(redis, actors["riders"][0]["id"], 6000)  # outside 3 km and 5 km, inside 8 km
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    [offer] = await offers(db, order_id)
    assert offer["rider_id"] == actors["riders"][0]["id"]


async def test_no_eligible_rider_waits_and_retries_without_using_attempts(world):
    c, actors, db, redis, ctx = world
    await place(redis, actors["riders"][0]["id"], 9000)  # beyond the widest ring (8 km)
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    assert await offers(db, order_id) == []
    async with db.connect() as conn:
        job = (
            await conn.execute(
                text("SELECT status, attempts, reschedules, run_at > clock_timestamp() FROM jobs")
            )
        ).one()
    assert tuple(job) == ("queued", 0, 1, True)


async def test_redis_down_means_no_rider_now_not_a_crash(world):
    c, actors, db, _, _ = world
    order_id = await ready_order(c, actors, db)
    broken = Redis.from_url("redis://localhost:1/0", socket_connect_timeout=0.5)
    async with db.begin() as conn:
        outcome = await dispatch_order(conn, broken, order_id)
    await broken.aclose()
    assert outcome.status == "no_rider"


async def test_order_cancelled_before_dispatch_gets_no_offer(world):
    c, actors, db, redis, ctx = world
    await place(redis, actors["riders"][0]["id"], 300)
    order_id = await ready_order(c, actors, db)
    await sql(db, "UPDATE orders SET status = 'CANCELLED' WHERE id = :id", id=order_id)
    await run_jobs(ctx)
    assert await offers(db, order_id) == []
    async with db.connect() as conn:
        assert (await conn.execute(text("SELECT status FROM jobs"))).scalar_one() == "done"


# ---------- races ----------


async def test_many_concurrent_dispatches_of_one_order_create_one_offer(world):
    c, actors, db, redis, _ = world
    for i, r in enumerate(actors["riders"]):
        await place(redis, r["id"], 200 + 100 * i)
    order_id = await ready_order(c, actors, db)

    async def attempt():
        async with db.begin() as conn:
            return await dispatch_order(conn, redis, order_id)

    outcomes = await asyncio.gather(*(attempt() for _ in range(10)))
    assert [o.status for o in outcomes].count("offered") == 1
    assert len(await offers(db, order_id)) == 1
    async with db.connect() as conn:
        assert (await conn.execute(text("SELECT sum(reserved) FROM riders"))).scalar_one() == 1


async def test_one_rider_cannot_be_reserved_beyond_capacity_by_competing_orders(world):
    c, actors, db, redis, _ = world
    only = actors["riders"][0]["id"]
    await place(redis, only, 300)  # capacity 1, the only rider with a position
    order_ids = [await ready_order(c, actors, db) for _ in range(4)]

    async def attempt(order_id):
        async with db.begin() as conn:
            return await dispatch_order(conn, redis, order_id)

    outcomes = await asyncio.gather(*(attempt(o) for o in order_ids))
    assert sorted(o.status for o in outcomes) == ["no_rider", "no_rider", "no_rider", "offered"]
    assert (await rider(db, only))["reserved"] == 1


async def test_database_refuses_to_overfill_a_rider(world):
    _, actors, db, _, _ = world
    with pytest.raises(IntegrityError, match="riders_capacity_ck"):
        await sql(db, "UPDATE riders SET reserved = 2 WHERE id = :id", id=actors["riders"][0]["id"])


# ---------- the 30 second timeout ----------


async def test_expired_offer_releases_the_slot_and_goes_to_the_next_rider(world):
    c, actors, db, redis, ctx = world
    first, second = actors["riders"][0]["id"], actors["riders"][1]["id"]
    await place(redis, first, 300)
    await place(redis, second, 700)
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    [offer] = await offers(db, order_id)
    await make_due(db, offer["id"])
    await run_jobs(ctx)  # timeout -> expire + new dispatch job -> offer to the next nearest rider

    expired, current = await offers(db, order_id)
    assert expired["rider_id"] == first and expired["status"] == "EXPIRED"
    assert current["rider_id"] == second and current["status"] == "PENDING" and current["attempt"] == 2
    assert (await rider(db, first))["reserved"] == 0 and (await rider(db, second))["reserved"] == 1
    async with db.connect() as conn:
        types = (
            (
                await conn.execute(
                    text("SELECT type FROM order_events WHERE order_id = :id ORDER BY seq"), {"id": order_id}
                )
            )
            .scalars()
            .all()
        )
    assert types[-3:] == ["OFFER_CREATED", "OFFER_EXPIRED", "OFFER_CREATED"]


async def test_timeout_that_wakes_early_waits_for_the_remaining_time(world):
    c, actors, db, redis, ctx = world
    await place(redis, actors["riders"][0]["id"], 300)
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    await sql(db, "UPDATE jobs SET run_at = clock_timestamp() WHERE kind = 'offer_timeout'")  # 30 s too early
    await run_jobs(ctx)
    [offer] = await offers(db, order_id)
    assert offer["status"] == "PENDING"
    async with db.connect() as conn:
        job = (
            await conn.execute(
                text("SELECT status, attempts, reschedules, run_at FROM jobs WHERE kind = 'offer_timeout'")
            )
        ).one()
    assert job.status == "queued" and job.attempts == 0 and job.reschedules == 1
    assert abs((job.run_at - offer["expires_at"]).total_seconds()) < 0.5


async def test_timeout_is_decided_by_expires_at_exactly(world):
    """t < expires_at: offer stays open; t >= expires_at: timeout wins. No grey zone."""
    c, actors, db, redis, ctx = world
    await place(redis, actors["riders"][0]["id"], 300)
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    [offer] = await offers(db, order_id)
    await sql(
        db,
        "UPDATE dispatch_offers SET created_at = clock_timestamp() - interval '30 seconds', "
        "expires_at = clock_timestamp() + interval '200 milliseconds' WHERE id = :id",
        id=offer["id"],
    )
    async with db.begin() as conn:
        assert (await expire_offer(conn, offer["id"], order_id)).status == "too_early"
    await asyncio.sleep(0.25)
    async with db.begin() as conn:
        assert (await expire_offer(conn, offer["id"], order_id)).status == "expired"


async def test_timeout_after_the_offer_was_closed_does_nothing(world):
    c, actors, db, redis, ctx = world
    rid = actors["riders"][0]["id"]
    await place(redis, rid, 300)
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    [offer] = await offers(db, order_id)
    await sql(  # e.g. the rider rejected it (Milestone D) and the slot was given back
        db,
        "UPDATE dispatch_offers SET status = 'REJECTED', responded_at = clock_timestamp() WHERE id = :id",
        id=offer["id"],
    )
    await sql(db, "UPDATE riders SET reserved = 0 WHERE id = :id", id=rid)
    async with db.begin() as conn:
        assert (await expire_offer(conn, offer["id"], order_id)).status == "already_closed"
    assert (await rider(db, rid))["reserved"] == 0


async def test_rider_is_not_asked_again_for_the_same_order_during_cooldown(world):
    c, actors, db, redis, ctx = world
    only = actors["riders"][0]["id"]
    await place(redis, only, 300)
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    [offer] = await offers(db, order_id)
    await make_due(db, offer["id"])
    await run_jobs(ctx)
    assert len(await offers(db, order_id)) == 1  # the only rider just timed out: not asked again yet

    await sql(db, "UPDATE dispatch_offers SET responded_at = clock_timestamp() - interval '121 seconds'")
    await sql(db, "UPDATE jobs SET run_at = clock_timestamp() WHERE kind = 'dispatch_order'")
    await run_jobs(ctx)
    second = (await offers(db, order_id))[-1]
    assert second["rider_id"] == only and second["status"] == "PENDING" and second["attempt"] == 2


# ---------- database guarantees (the last line of defence) ----------


async def _insert_offer(
    db, order_id, rider_id, status="PENDING", responded="NULL", expires="now() + interval '30 s'"
):
    await sql(
        db,
        "INSERT INTO dispatch_offers "
        "(order_id, rider_id, status, attempt, created_at, expires_at, responded_at) "
        f"VALUES (:o, :r, '{status}', 1, clock_timestamp() - interval '1 minute', "
        f"{expires}, {responded})",
        o=order_id,
        r=rider_id,
    )


async def test_database_allows_only_one_open_offer_per_order(world):
    c, actors, db, _, _ = world
    order_id = await ready_order(c, actors, db)
    await _insert_offer(db, order_id, actors["riders"][0]["id"])
    with pytest.raises(IntegrityError, match="offers_one_pending_per_order_uq"):
        await _insert_offer(db, order_id, actors["riders"][1]["id"])


async def test_database_allows_only_one_accepted_offer_per_order(world):
    c, actors, db, _, _ = world
    order_id = await ready_order(c, actors, db)
    await _insert_offer(db, order_id, actors["riders"][0]["id"], "ACCEPTED", "now()")
    with pytest.raises(IntegrityError, match="offers_one_accepted_per_order_uq"):
        await _insert_offer(db, order_id, actors["riders"][1]["id"], "ACCEPTED", "now()")


@pytest.mark.parametrize(
    ("responded", "expires"),
    [
        ("now()", "now() - interval '1 second'"),  # accepted after the offer expired
        ("now() + interval '30 seconds'", "now() + interval '30 seconds'"),  # exactly at expiry: too late
        ("NULL", "now() + interval '30 seconds'"),  # accepted with no time recorded
    ],
)
async def test_database_refuses_late_or_untimed_acceptance(world, responded, expires):
    c, actors, db, _, _ = world
    order_id = await ready_order(c, actors, db)
    with pytest.raises(IntegrityError, match="offers_accept_in_time_ck|offers_responded_ck"):
        await _insert_offer(db, order_id, actors["riders"][0]["id"], "ACCEPTED", responded, expires)
