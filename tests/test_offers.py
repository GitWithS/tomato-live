"""Rider offer actions on REAL Postgres and Redis: list, accept, reject, expiry races, capacity lifecycle."""

import asyncio
import uuid

import pytest
from sqlalchemy import text

from app.auth.tokens import issue_token
from app.dispatch.offers import accept_offer
from app.dispatch.service import expire_offer
from tests.conftest import DISPATCH_SETTINGS as SETTINGS
from tests.dispatch_support import make_due, offers, place, ready_order, rider, run_jobs, sql

ADMIN = issue_token(
    uuid.uuid4(), "admin", secret=SETTINGS.jwt_secret, issuer=SETTINGS.jwt_issuer, ttl_seconds=600
)


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def offered(world, metres: tuple[float, ...] = (300, 700)) -> tuple[uuid.UUID, dict, list[dict]]:
    """A READY order already offered (by the worker) to the nearest rider. Returns (order, offer, riders)."""
    c, actors, db, redis, ctx = world
    riders = actors["riders"][: len(metres)]
    for r, m in zip(riders, metres, strict=True):
        await place(redis, r["id"], m)
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    [offer] = await offers(db, order_id)
    return order_id, offer, riders


async def accept(c, rider_: dict, offer_id) -> object:
    return await c.post(f"/api/riders/{rider_['id']}/offers/{offer_id}/accept", headers=auth(rider_["token"]))


async def reject(c, rider_: dict, offer_id, reason: str | None = None) -> object:
    return await c.post(
        f"/api/riders/{rider_['id']}/offers/{offer_id}/reject",
        json={"reason": reason} if reason else None,
        headers=auth(rider_["token"]),
    )


async def order_json(c, actors, order_id) -> dict:
    r = await c.get(f"/api/orders/{order_id}", headers=auth(actors["customers"][0]["token"]))
    assert r.status_code == 200, r.text
    return r.json()


async def event_types(db, order_id) -> list[str]:
    async with db.connect() as conn:
        rows = await conn.execute(
            text("SELECT type FROM order_events WHERE order_id = :id ORDER BY seq"), {"id": order_id}
        )
        return list(rows.scalars())


async def set_status(c, order_id, status: str, token: str) -> object:
    return await c.post(f"/api/orders/{order_id}/status", json={"status": status}, headers=auth(token))


# ---------- GET /api/riders/:id/offers ----------


async def test_rider_sees_their_open_offer_in_contract_shape(world):
    c, actors, *_ = world
    order_id, offer, (first, second) = await offered(world)
    r = await c.get(f"/api/riders/{first['id']}/offers", headers=auth(first["token"]))
    assert r.status_code == 200
    [item] = r.json()["offers"]
    assert item["offer_id"] == str(offer["id"]) and item["order_id"] == str(order_id)  # frozen contract keys
    assert item["status"] == "PENDING" and 0 < item["expires_in_seconds"] <= 30
    assert item["pickup"]["restaurant_id"] == actors["restaurants"][0]["id"]
    assert item["dropoff"] == {"lat": 12.98, "lng": 77.60} and item["total"] == 80.0
    r = await c.get(f"/api/riders/{second['id']}/offers", headers=auth(second["token"]))
    assert r.json() == {"offers": []}


async def test_offer_list_is_private_but_admin_may_read(world):
    c, *_ = world
    _, _, (first, second) = await offered(world)
    assert (
        await c.get(f"/api/riders/{first['id']}/offers", headers=auth(second["token"]))
    ).status_code == 403
    r = await c.get(f"/api/riders/{first['id']}/offers", headers=auth(ADMIN))
    assert r.status_code == 200 and len(r.json()["offers"]) == 1


async def test_expired_offer_is_not_listed_even_before_the_timeout_job_runs(world):
    c, _, db, *_ = world
    _, offer, (first, _) = await offered(world)
    await make_due(db, offer["id"])
    r = await c.get(f"/api/riders/{first['id']}/offers", headers=auth(first["token"]))
    assert r.json() == {"offers": []}


# ---------- accept ----------


async def test_accept_assigns_the_rider_and_moves_the_slot_to_active_load(world):
    c, actors, db, _, ctx = world
    order_id, offer, (first, _) = await offered(world)
    r = await accept(c, first, offer["id"])
    assert r.status_code == 200, r.text
    assert r.json()["status"] == "ACCEPTED" and r.json()["order_id"] == str(order_id)

    row = await rider(db, first["id"])
    assert (row["reserved"], row["active_load"]) == (0, 1)
    body = await order_json(c, actors, order_id)
    assert body["status"] == "READY" and body["rider_id"] == first["id"]
    assert body["dispatch"]["state"] == "ASSIGNED" and body["dispatch"]["assigned_at"] is not None
    assert (await event_types(db, order_id))[-1] == "RIDER_ASSIGNED"
    # The assigned rider can now see the order; the timeout job later finds nothing to do.
    assert (await c.get(f"/api/orders/{order_id}", headers=auth(first["token"]))).status_code == 200
    await sql(db, "UPDATE jobs SET run_at = clock_timestamp() WHERE kind = 'offer_timeout'")
    await run_jobs(ctx)
    assert [o["status"] for o in await offers(db, order_id)] == ["ACCEPTED"]
    assert (await rider(db, first["id"]))["active_load"] == 1


async def test_repeating_a_successful_accept_is_safe(world):
    c, _, db, *_ = world
    _, offer, (first, _) = await offered(world)
    assert (await accept(c, first, offer["id"])).status_code == 200
    again = await accept(c, first, offer["id"])
    assert again.status_code == 200 and again.json()["status"] == "ACCEPTED"
    assert (await rider(db, first["id"]))["active_load"] == 1  # counted once


async def test_accept_after_expiry_is_409_and_changes_nothing(world):
    c, _, db, *_ = world
    order_id, offer, (first, _) = await offered(world)
    await make_due(db, offer["id"])  # expired, but the timeout job has not run yet: still PENDING
    r = await accept(c, first, offer["id"])
    assert r.status_code == 409 and r.json()["error"]["code"] == "OFFER_EXPIRED"
    assert (await offers(db, order_id))[0]["status"] == "PENDING"
    assert (await rider(db, first["id"]))["active_load"] == 0


async def test_accept_just_before_expiry_wins(world):
    c, _, db, *_ = world
    order_id, offer, (first, _) = await offered(world)
    await sql(
        db,
        "UPDATE dispatch_offers SET created_at = clock_timestamp() - interval '30 seconds', "
        "expires_at = clock_timestamp() + interval '400 milliseconds' WHERE id = :id",
        id=offer["id"],
    )
    r = await accept(c, first, offer["id"])
    assert r.status_code == 200
    assert (await offers(db, order_id))[0]["status"] == "ACCEPTED"


async def test_accept_racing_the_timeout_has_exactly_one_winner(world):
    """Accept wins iff t < expires_at, timeout iff t >= expires_at; both lock the order first."""
    c, actors, db, redis, ctx = world
    first = actors["riders"][0]
    await place(redis, first["id"], 300)
    winners = []
    for delay_ms in (0, 2, 5, 10, 20, 0, 2, 5, 10, 20):
        order_id = await ready_order(c, actors, db)
        await run_jobs(ctx)
        [offer] = [o for o in await offers(db, order_id) if o["status"] == "PENDING"]
        await sql(
            db,
            "UPDATE dispatch_offers SET created_at = clock_timestamp() - interval '30 seconds', "
            "expires_at = clock_timestamp() + make_interval(secs => :s) WHERE id = :id",
            s=delay_ms / 1000,
            id=offer["id"],
        )

        async def try_accept(oid=offer["id"]):
            try:
                await accept_offer(db, uuid.UUID(first["id"]), oid)
                return "accepted"
            except Exception as exc:  # noqa: BLE001 - the 409 OFFER_EXPIRED path
                return getattr(exc, "code", type(exc).__name__)

        async def try_expire(oid=offer["id"], order=order_id):
            async with db.begin() as conn:
                return (await expire_offer(conn, oid, order)).status

        a, e = await asyncio.gather(try_accept(), try_expire())
        if a != "accepted" and e == "too_early":
            # Timeout ran a moment BEFORE expiry, accept arrived a moment AFTER: neither wins yet.
            # The offer stays PENDING and the rescheduled timeout expires it.
            assert a == "OFFER_EXPIRED"
            await asyncio.sleep(0.03)
            assert await try_expire() == "expired"
            e = "expired"
        status = (await offers(db, order_id))[0]["status"]
        row = await rider(db, first["id"])
        if status == "ACCEPTED":
            assert a == "accepted" and e in ("already_closed", "too_early")
            winners.append("accept")
        else:
            assert status == "EXPIRED" and a == "OFFER_EXPIRED" and e == "expired"
            winners.append("timeout")
        assert row["reserved"] == 0  # never a leaked reservation, whoever won
        # Free the rider again for the next round.
        await sql(db, "UPDATE riders SET active_load = 0 WHERE id = :id", id=first["id"])
        await sql(db, "UPDATE orders SET status = 'CANCELLED' WHERE id = :id", id=order_id)
        await sql(
            db,
            "UPDATE dispatch_offers SET status = 'CANCELLED', responded_at = clock_timestamp() "
            "WHERE order_id = :id AND status = 'PENDING'",
            id=order_id,
        )
        await sql(db, "DELETE FROM jobs")
        await sql(db, "UPDATE dispatch_offers SET responded_at = clock_timestamp() - interval '1 hour'")
    assert set(winners) <= {"accept", "timeout"} and len(winners) == 10


async def test_late_rider_loses_to_the_next_rider(world):
    """Rider 1 timed out; rider 2 got the order. Rider 1 accepting now is refused; rider 2 wins."""
    c, _, db, _, ctx = world
    order_id, offer1, (first, second) = await offered(world)
    await make_due(db, offer1["id"])
    await run_jobs(ctx)
    offer2 = (await offers(db, order_id))[-1]
    late, ok = await asyncio.gather(accept(c, first, offer1["id"]), accept(c, second, offer2["id"]))
    assert late.status_code == 409 and late.json()["error"]["code"] in ("OFFER_EXPIRED",)
    assert ok.status_code == 200
    async with db.connect() as conn:
        assert (
            await conn.execute(text("SELECT rider_id::text FROM orders WHERE id = :id"), {"id": order_id})
        ).scalar_one() == second["id"]


async def test_rider_cannot_accept_someone_elses_offer(world):
    c, *_ = world
    _, offer, (first, second) = await offered(world)
    r = await accept(c, second, offer["id"])  # own path, other rider's offer
    assert r.status_code == 404 and r.json()["error"]["code"] == "OFFER_NOT_FOUND"
    r = await c.post(f"/api/riders/{first['id']}/offers/{offer['id']}/accept", headers=auth(second["token"]))
    assert r.status_code == 403  # someone else's path
    r = await accept(c, first, uuid.uuid4())
    assert r.status_code == 404


async def test_rider_with_capacity_two_can_hold_two_orders(world):
    c, actors, db, redis, ctx = world
    first = actors["riders"][0]
    await sql(db, "UPDATE riders SET capacity = 2 WHERE id = :id", id=first["id"])
    await place(redis, first["id"], 300)
    orders = [await ready_order(c, actors, db) for _ in range(3)]
    await run_jobs(ctx)  # the three dispatch jobs run side by side: any two of them win the two slots
    mine = (await c.get(f"/api/riders/{first['id']}/offers", headers=auth(first["token"]))).json()["offers"]
    assert len(mine) == 2  # two slots reserved; the third order waits
    for o in mine:
        assert (await accept(c, first, o["offer_id"])).status_code == 200
    row = await rider(db, first["id"])
    assert (row["reserved"], row["active_load"]) == (0, 2)
    assert sorted([len(await offers(db, o)) for o in orders]) == [0, 1, 1]  # exactly one order still waits


# ---------- reject (extra endpoint, ADR-0010) ----------


async def test_reject_frees_the_slot_and_the_next_rider_gets_the_order(world):
    c, _, db, _, ctx = world
    order_id, offer, (first, second) = await offered(world)
    r = await reject(c, first, offer["id"], "too far")
    assert r.status_code == 200 and r.json()["status"] == "REJECTED"
    assert (await rider(db, first["id"]))["reserved"] == 0
    await run_jobs(ctx)  # the queued dispatch job runs at once
    rejected, current = await offers(db, order_id)
    assert (
        rejected["status"] == "REJECTED" and current["rider_id"] == second["id"] and current["attempt"] == 2
    )
    assert (await event_types(db, order_id))[-2:] == ["OFFER_REJECTED", "OFFER_CREATED"]


async def test_reject_and_accept_cannot_both_happen(world):
    c, *_ = world
    _, offer, (first, _) = await offered(world)
    assert (await reject(c, first, offer["id"])).status_code == 200
    assert (await reject(c, first, offer["id"])).status_code == 200  # repeat is safe
    r = await accept(c, first, offer["id"])
    assert r.status_code == 409 and r.json()["error"]["code"] == "OFFER_NOT_PENDING"


async def test_reject_after_accept_is_refused(world):
    c, _, db, *_ = world
    _, offer, (first, _) = await offered(world)
    assert (await accept(c, first, offer["id"])).status_code == 200
    r = await reject(c, first, offer["id"])
    assert r.status_code == 409 and r.json()["error"]["details"]["status"] == "ACCEPTED"
    assert (await rider(db, first["id"]))["active_load"] == 1


async def test_reject_after_expiry_is_409(world):
    c, _, db, *_ = world
    _, offer, (first, _) = await offered(world)
    await make_due(db, offer["id"])
    r = await reject(c, first, offer["id"])
    assert r.status_code == 409 and r.json()["error"]["code"] == "OFFER_EXPIRED"


# ---------- capacity comes back: cancel and delivery ----------


async def test_cancelling_an_offered_order_cancels_the_offer_and_frees_the_slot(world):
    c, actors, db, _, ctx = world
    order_id, offer, (first, _) = await offered(world)
    assert (await set_status(c, order_id, "CANCELLED", ADMIN)).status_code == 200
    assert (await offers(db, order_id))[0]["status"] == "CANCELLED"
    assert (await rider(db, first["id"]))["reserved"] == 0
    assert (await event_types(db, order_id))[-2:] == ["STATUS_CHANGED", "OFFER_CANCELLED"]
    r = await accept(c, first, offer["id"])
    assert r.status_code == 409 and r.json()["error"]["code"] == "OFFER_NOT_PENDING"
    await make_due(db, offer["id"])
    await run_jobs(ctx)  # the old timeout job is now a no-op
    assert (await order_json(c, actors, order_id))["dispatch"]["state"] == "CANCELLED"


async def test_cancelling_an_assigned_order_frees_the_riders_load(world):
    c, _, db, *_ = world
    order_id, offer, (first, _) = await offered(world)
    await accept(c, first, offer["id"])
    assert (await set_status(c, order_id, "CANCELLED", ADMIN)).status_code == 200
    row = await rider(db, first["id"])
    assert (row["reserved"], row["active_load"]) == (0, 0)


async def test_delivery_frees_the_riders_load_and_the_rider_can_take_new_work(world):
    c, actors, db, _, ctx = world
    order_id, offer, (first, _) = await offered(world)
    await accept(c, first, offer["id"])
    assert (await set_status(c, order_id, "PICKED_UP", first["token"])).status_code == 200
    assert (await rider(db, first["id"]))["active_load"] == 1  # still carrying it
    assert (await set_status(c, order_id, "DELIVERED", first["token"])).status_code == 200
    assert (await rider(db, first["id"]))["active_load"] == 0
    next_order = await ready_order(c, actors, db)
    await run_jobs(ctx)
    assert (await offers(db, next_order))[0]["rider_id"] == first["id"]  # capacity 1 is free again


async def test_cancel_racing_accept_never_leaks_capacity(world):
    c, _, db, *_ = world
    for _ in range(5):
        order_id, offer, (first,) = await offered(world, (300,))
        results = await asyncio.gather(
            accept(c, first, offer["id"]), set_status(c, order_id, "CANCELLED", ADMIN)
        )
        assert results[1].status_code == 200  # an admin cancel of a READY order always succeeds
        assert results[0].status_code in (200, 409)
        row = await rider(db, first["id"])
        assert (row["reserved"], row["active_load"]) == (0, 0)  # whichever went first, all is released
        await sql(db, "DELETE FROM jobs")
        await sql(db, "UPDATE dispatch_offers SET responded_at = clock_timestamp() - interval '1 hour'")


async def test_order_json_shows_the_dispatch_progress(world):
    c, actors, db, redis, ctx = world
    first = actors["riders"][0]
    order_id = await ready_order(c, actors, db)
    assert (await order_json(c, actors, order_id))["dispatch"]["state"] == "SEARCHING"
    await place(redis, first["id"], 300)
    await run_jobs(ctx)
    d = (await order_json(c, actors, order_id))["dispatch"]
    assert d["state"] == "OFFERED" and d["attempts"] == 1 and d["current_offer"]["rider_id"] == first["id"]
    await accept(c, first, d["current_offer"]["offer_id"])
    d = (await order_json(c, actors, order_id))["dispatch"]
    assert d["state"] == "ASSIGNED" and d["rider_id"] == first["id"] and d["current_offer"] is None


@pytest.mark.parametrize("status", ["PLACED", "ACCEPTED"])
async def test_dispatch_state_before_ready_is_not_started(world, status):
    c, actors, db, *_ = world
    order_id = await ready_order(c, actors, db)
    await sql(db, "UPDATE orders SET status = :s WHERE id = :id", s=status, id=order_id)
    assert (await order_json(c, actors, order_id))["dispatch"]["state"] == "NOT_STARTED"
