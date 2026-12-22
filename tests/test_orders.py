"""Orders API: money rules, idempotent creation (including concurrency), visibility, transitions and races."""

import asyncio
import uuid

import pytest
from sqlalchemy import text

from app.main import create_app
from tests.conftest import client_for, make_settings

NEAR = {"lat": 12.9716, "lng": 77.5946}
ITEMS = [
    {"name": "Masala Dosa", "qty": 2, "unit_price": 249.50},
    {"name": "Filter Coffee", "qty": 1, "price": 99.99},
]


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
async def api(db, redis_client):
    """A client plus two customers, two restaurants and one rider created through the evaluator hook."""
    app = create_app(make_settings(eval_enabled=True))
    async for c in client_for(app):
        actors = (
            await c.post(
                "/api/eval/actors", json={"riders": 1, "restaurants": 2, "customers": 2, "near": NEAR}
            )
        ).json()
        yield c, actors, db


def order_body(restaurant_id: str, items=ITEMS) -> dict:
    return {"restaurant_id": restaurant_id, "items": items, "delivery": {"lat": 12.98, "lng": 77.60}}


async def create(c, actors, *, key=None, body=None, customer=0):
    cust = actors["customers"][customer]
    body = body or order_body(actors["restaurants"][0]["id"])
    return await c.post(
        "/api/orders", json=body, headers={**auth(cust["token"]), "Idempotency-Key": key or str(uuid.uuid4())}
    )


async def mark_paid(db, order_id: str) -> None:
    async with db.begin() as conn:
        await conn.execute(text("UPDATE orders SET payment_status = 'PAID' WHERE id = :id"), {"id": order_id})


# ---------- creation and money ----------


async def test_create_order_contract_and_total(api):
    c, actors, _ = api
    r = await create(c, actors)
    assert r.status_code == 201, r.text
    o = r.json()
    assert {"id", "status", "total"} <= set(o)
    assert o["status"] == "PLACED" and o["payment_status"] == "PENDING"
    assert o["total"] == 598.99  # 2 x 249.50 + 1 x 99.99, quantities included
    assert o["items"][1] == {"name": "Filter Coffee", "qty": 1, "unit_price": 99.99}


@pytest.mark.parametrize(
    "items",
    [
        [{"name": "x", "qty": 1, "unit_price": 10.999}],  # 3 decimal places: rejected, never rounded
        [{"name": "x", "qty": 0, "unit_price": 10}],
        [{"name": "x", "qty": 101, "unit_price": 10}],
        [{"name": "x", "qty": 1, "unit_price": 0}],
        [{"name": "x", "qty": 1, "unit_price": -5}],
        [{"name": "x", "qty": 1, "unit_price": 1_000_000.01}],
        [{"name": "", "qty": 1, "unit_price": 10}],
        [],
        [{"name": "x", "qty": 1, "unit_price": 1}] * 51,
    ],
)
async def test_invalid_money_and_items_rejected(api, items):
    c, actors, _ = api
    r = await create(c, actors, body=order_body(actors["restaurants"][0]["id"], items))
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "VALIDATION_ERROR"


async def test_top_level_lat_lng_alias_accepted(api):
    c, actors, _ = api
    body = {"restaurant_id": actors["restaurants"][0]["id"], "items": ITEMS, "lat": 12.98, "lng": 77.6}
    r = await create(c, actors, body=body)
    assert r.status_code == 201
    assert r.json()["delivery"] == {"lat": 12.98, "lng": 77.6}


async def test_unknown_restaurant_rejected(api):
    c, actors, _ = api
    r = await create(c, actors, body=order_body(str(uuid.uuid4())))
    assert r.status_code == 422 and r.json()["error"]["code"] == "UNKNOWN_RESTAURANT"


async def test_only_customers_create_orders(api):
    c, actors, _ = api
    r = await c.post(
        "/api/orders",
        json=order_body(actors["restaurants"][0]["id"]),
        headers={**auth(actors["riders"][0]["token"]), "Idempotency-Key": "k1"},
    )
    assert r.status_code == 403


async def test_missing_idempotency_key_is_400(api):
    c, actors, _ = api
    r = await c.post(
        "/api/orders",
        json=order_body(actors["restaurants"][0]["id"]),
        headers=auth(actors["customers"][0]["token"]),
    )
    assert r.status_code == 400 and r.json()["error"]["code"] == "IDEMPOTENCY_KEY_REQUIRED"


# ---------- idempotency ----------


async def test_same_key_same_body_replays_original(api):
    c, actors, db = api
    first = await create(c, actors, key="dup-1")
    second = await create(c, actors, key="dup-1")
    assert first.status_code == second.status_code == 201
    assert second.json() == first.json()
    assert second.headers["idempotent-replayed"] == "true"
    async with db.connect() as conn:
        assert (await conn.execute(text("SELECT count(*) FROM orders"))).scalar_one() == 1


async def test_same_key_different_body_rejected(api):
    c, actors, _ = api
    await create(c, actors, key="dup-2")
    r = await create(c, actors, key="dup-2", body=order_body(actors["restaurants"][1]["id"]))
    assert r.status_code == 422 and r.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"


async def test_keys_are_scoped_per_customer(api):
    c, actors, db = api
    a = await create(c, actors, key="shared", customer=0)
    b = await create(c, actors, key="shared", customer=1)
    assert a.status_code == b.status_code == 201 and a.json()["id"] != b.json()["id"]


async def test_concurrent_duplicates_create_exactly_one_order(api):
    c, actors, db = api
    responses = await asyncio.gather(*(create(c, actors, key="race-1") for _ in range(20)))
    assert {r.status_code for r in responses} == {201}
    assert len({r.json()["id"] for r in responses}) == 1
    async with db.connect() as conn:
        assert (await conn.execute(text("SELECT count(*) FROM orders"))).scalar_one() == 1


async def test_failed_create_does_not_burn_the_key(api):
    """A rejected request rolls back its idempotency claim, so the client can retry with the same key."""
    c, actors, _ = api
    bad = await create(c, actors, key="retry-me", body=order_body(str(uuid.uuid4())))
    assert bad.status_code == 422
    good = await create(c, actors, key="retry-me")
    assert good.status_code == 201


# ---------- visibility ----------


async def test_visibility(api):
    c, actors, _ = api
    order_id = (await create(c, actors)).json()["id"]
    assert (
        await c.get(f"/api/orders/{order_id}", headers=auth(actors["customers"][0]["token"]))
    ).status_code == 200
    assert (
        await c.get(f"/api/orders/{order_id}", headers=auth(actors["restaurants"][0]["token"]))
    ).status_code == 200
    # Not a party to the order: 404, so ids can't be probed.
    assert (
        await c.get(f"/api/orders/{order_id}", headers=auth(actors["customers"][1]["token"]))
    ).status_code == 404
    assert (
        await c.get(f"/api/orders/{order_id}", headers=auth(actors["restaurants"][1]["token"]))
    ).status_code == 404
    assert (
        await c.get(f"/api/orders/{order_id}", headers=auth(actors["riders"][0]["token"]))
    ).status_code == 404
    assert (await c.get(f"/api/orders/{order_id}")).status_code == 401


# ---------- transitions ----------


async def test_accept_before_payment_is_409(api):
    c, actors, _ = api
    order_id = (await create(c, actors)).json()["id"]
    r = await c.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers=auth(actors["restaurants"][0]["token"]),
    )
    assert r.status_code == 409 and r.json()["error"]["code"] == "PAYMENT_REQUIRED"


async def test_lifecycle_and_event_log(api):
    c, actors, db = api
    order_id = (await create(c, actors)).json()["id"]
    await mark_paid(db, order_id)
    rest = auth(actors["restaurants"][0]["token"])
    r = await c.post(
        f"/api/orders/{order_id}/status", json={"status": "accepted"}, headers=rest
    )  # case-insensitive
    assert r.status_code == 200 and r.json()["status"] == "ACCEPTED"
    r = await c.post(f"/api/orders/{order_id}/status", json={"status": "READY"}, headers=rest)
    assert r.status_code == 200 and r.json()["status"] == "READY"
    async with db.connect() as conn:
        events = (
            await conn.execute(
                text(
                    "SELECT seq, type, payload->>'to' AS to FROM order_events "
                    "WHERE order_id = :id ORDER BY seq"
                ),
                {"id": order_id},
            )
        ).all()
        seq = (
            await conn.execute(text("SELECT event_seq FROM orders WHERE id = :id"), {"id": order_id})
        ).scalar_one()
    assert [(e.seq, e.type, e.to) for e in events] == [
        (1, "ORDER_PLACED", None),
        (2, "STATUS_CHANGED", "ACCEPTED"),
        (3, "STATUS_CHANGED", "READY"),
    ]
    assert seq == 3  # gap-free and matches the last event


async def test_illegal_transition_reports_allowed_next(api):
    c, actors, _ = api
    order_id = (await create(c, actors)).json()["id"]
    r = await c.post(
        f"/api/orders/{order_id}/status",
        json={"status": "DELIVERED"},
        headers=auth(actors["restaurants"][0]["token"]),
    )
    assert r.status_code == 409
    err = r.json()["error"]
    assert err["code"] == "ILLEGAL_TRANSITION" and set(err["details"]["allowed"]) == {"ACCEPTED", "CANCELLED"}


async def test_unknown_status_is_422(api):
    c, actors, _ = api
    order_id = (await create(c, actors)).json()["id"]
    r = await c.post(
        f"/api/orders/{order_id}/status",
        json={"status": "TELEPORTED"},
        headers=auth(actors["restaurants"][0]["token"]),
    )
    assert r.status_code == 422 and r.json()["error"]["code"] == "UNKNOWN_STATUS"


async def test_customer_can_cancel_placed_order_with_reason(api):
    c, actors, _ = api
    order_id = (await create(c, actors)).json()["id"]
    r = await c.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED", "reason": "ordered by mistake"},
        headers=auth(actors["customers"][0]["token"]),
    )
    assert r.status_code == 200
    assert r.json()["status"] == "CANCELLED" and r.json()["cancel_reason"] == "ordered by mistake"


async def test_concurrent_accepts_exactly_one_wins(api):
    """Two simultaneous ACCEPTs: the order-row lock serialises them, so one is 200 and the other 409."""
    c, actors, db = api
    order_id = (await create(c, actors)).json()["id"]
    await mark_paid(db, order_id)
    rest = auth(actors["restaurants"][0]["token"])
    results = await asyncio.gather(
        *(
            c.post(f"/api/orders/{order_id}/status", json={"status": "ACCEPTED"}, headers=rest)
            for _ in range(10)
        )
    )
    codes = sorted(r.status_code for r in results)
    assert codes.count(200) == 1 and codes.count(409) == 9
    async with db.connect() as conn:
        n = (
            await conn.execute(
                text(
                    "SELECT count(*) FROM order_events WHERE order_id = :id AND payload->>'to' = 'ACCEPTED'"
                ),
                {"id": order_id},
            )
        ).scalar_one()
    assert n == 1
