"""Payment webhook: signature, freshness, replay, validation and payment rules."""

import asyncio
import hashlib
import hmac
import json
import time
import uuid

import pytest
from sqlalchemy import text

from app.main import create_app
from app.payments.signature import parse_header
from tests.conftest import client_for, make_settings

SECRET = "whsec_aiopen_r2_test"
NEAR = {"lat": 12.9716, "lng": 77.5946}
ITEMS = [
    {"name": "Masala Dosa", "qty": 2, "unit_price": 249.50},
    {"name": "Coffee", "qty": 1, "unit_price": 99.99},
]
TOTAL = 598.99


def sign(raw: bytes, *, secret: str = SECRET, t: int | None = None) -> str:
    t = int(time.time()) if t is None else t
    v1 = hmac.new(secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
    return f"t={t},v1={v1}"


def event(
    order_id: str, amount=TOTAL, *, event_id: str | None = None, type_: str = "payment.succeeded"
) -> bytes:
    body = {
        "id": event_id or f"evt_{uuid.uuid4().hex}",
        "type": type_,
        "data": {"order_id": order_id, "amount": amount},
    }
    return json.dumps(body).encode()


@pytest.fixture
async def ctx(db, redis_client):
    """Client, actors and one PLACED order worth 598.99."""
    async for c in client_for(create_app(make_settings(eval_enabled=True))):
        actors = (
            await c.post("/api/eval/actors", json={"restaurants": 1, "customers": 1, "near": NEAR})
        ).json()
        order = await c.post(
            "/api/orders",
            json={"restaurant_id": actors["restaurants"][0]["id"], "items": ITEMS, "delivery": NEAR},
            headers={"Authorization": f"Bearer {actors['customers'][0]['token']}", "Idempotency-Key": "o1"},
        )
        yield c, actors, order.json()["id"], db


async def post(c, raw: bytes, signature: str | None):
    headers = {"content-type": "application/json"}
    if signature is not None:
        headers["X-Signature"] = signature
    return await c.post("/api/payments/webhook", content=raw, headers=headers)


async def order_row(db, order_id: str):
    async with db.connect() as conn:
        return (
            await conn.execute(
                text("SELECT status, payment_status FROM orders WHERE id = :id"), {"id": order_id}
            )
        ).one()


async def payment_count(db, order_id: str, status: str = "succeeded") -> int:
    async with db.connect() as conn:
        return (
            await conn.execute(
                text("SELECT count(*) FROM payments WHERE order_id = :id AND status = :s"),
                {"id": order_id, "s": status},
            )
        ).scalar_one()


# ---------- happy path ----------


async def test_valid_payment_marks_order_paid_and_unlocks_accept(ctx):
    c, actors, order_id, db = ctx
    raw = event(order_id)
    r = await post(c, raw, sign(raw))
    assert r.status_code == 200, r.text
    assert r.json() == {"result": "paid", "order_id": order_id}
    assert (await order_row(db, order_id)).payment_status == "PAID"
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
    assert types == ["ORDER_PLACED", "PAYMENT_CONFIRMED"]
    accept = await c.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {actors['restaurants'][0]['token']}"},
    )
    assert accept.status_code == 200


async def test_any_matching_v1_is_accepted(ctx):
    c, _, order_id, _ = ctx
    raw = event(order_id)
    t = int(time.time())
    good = sign(raw, t=t).split("v1=")[1]
    r = await post(c, raw, f"t={t},v1={'0' * 64},v1={good}")
    assert r.status_code == 200


# ---------- forged, stale, malformed ----------


@pytest.mark.parametrize("header", [None, "", "garbage", "t=abc,v1=ff", "t=123", "v1=abcd"])
async def test_missing_or_malformed_header_is_400(ctx, header):
    c, _, order_id, _ = ctx
    r = await post(c, event(order_id), header)
    assert r.status_code == 400
    assert r.json()["error"]["code"] == "INVALID_SIGNATURE_HEADER"


async def test_forged_signature_is_401(ctx):
    c, _, order_id, db = ctx
    raw = event(order_id)
    r = await post(c, raw, sign(raw, secret="whsec_attacker"))
    assert r.status_code == 401 and r.json()["error"]["code"] == "INVALID_SIGNATURE"
    assert (await order_row(db, order_id)).payment_status == "PENDING"


async def test_body_tampered_after_signing_is_401(ctx):
    c, _, order_id, _ = ctx
    raw = event(order_id, amount=1.00)
    signature = sign(raw)
    tampered = raw.replace(b"1.0", b"2.0")
    r = await post(c, tampered, signature)
    assert r.status_code == 401


async def test_reserialised_json_breaks_the_signature(ctx):
    """Why the raw body matters: same JSON, different spacing -> different bytes -> invalid signature."""
    c, _, order_id, _ = ctx
    raw = event(order_id)
    signature = sign(raw)
    respaced = json.dumps(json.loads(raw), separators=(",", ":")).encode()
    assert respaced != raw
    r = await post(c, respaced, signature)
    assert r.status_code == 401


@pytest.mark.parametrize("offset", [-301, 301])
async def test_stale_or_future_timestamp_is_400(ctx, offset):
    c, _, order_id, db = ctx
    raw = event(order_id)
    r = await post(c, raw, sign(raw, t=int(time.time()) + offset))
    assert r.status_code == 400 and r.json()["error"]["code"] == "TIMESTAMP_OUT_OF_TOLERANCE"
    assert (await order_row(db, order_id)).payment_status == "PENDING"


# ---------- replay ----------


async def test_replayed_event_id_is_409_and_applied_once(ctx):
    c, _, order_id, db = ctx
    raw = event(order_id, event_id="evt_replay_1")
    assert (await post(c, raw, sign(raw))).status_code == 200
    again = await post(c, raw, sign(raw))
    assert again.status_code == 409 and again.json()["error"]["code"] == "DUPLICATE_EVENT"
    assert await payment_count(db, order_id) == 1


async def test_concurrent_duplicate_events_apply_once(ctx):
    c, _, order_id, db = ctx
    raw = event(order_id, event_id="evt_race_1")
    results = await asyncio.gather(*(post(c, raw, sign(raw)) for _ in range(10)))
    codes = sorted(r.status_code for r in results)
    assert codes.count(200) == 1 and codes.count(409) == 9
    assert await payment_count(db, order_id) == 1


# ---------- validation ----------


@pytest.mark.parametrize("amount", ["598.99", True, None, -1, 0, 598.991, "NaN"])
async def test_malformed_amount_is_422(ctx, amount):
    c, _, order_id, db = ctx
    raw = event(order_id, amount=amount)
    r = await post(c, raw, sign(raw))
    assert r.status_code == 422 and r.json()["error"]["code"] == "VALIDATION_ERROR"
    assert (await order_row(db, order_id)).payment_status == "PENDING"


async def test_non_json_body_is_422(ctx):
    c, _, _, _ = ctx
    raw = b"not json"
    r = await post(c, raw, sign(raw))
    assert r.status_code == 422


# ---------- business rules ----------


async def test_amount_mismatch_is_422_and_order_stays_unpaid(ctx):
    c, _, order_id, db = ctx
    raw = event(order_id, amount=59899)  # e.g. paise instead of rupees: never converted, never accepted
    r = await post(c, raw, sign(raw))
    assert r.status_code == 422 and r.json()["error"]["code"] == "AMOUNT_MISMATCH"
    assert (await order_row(db, order_id)).payment_status == "PENDING"


async def test_unknown_order_is_404_and_still_recorded(ctx):
    c, _, _, _ = ctx
    raw = event(str(uuid.uuid4()), event_id="evt_unknown_1")
    assert (await post(c, raw, sign(raw))).status_code == 404
    assert (
        await post(c, raw, sign(raw))
    ).status_code == 409  # a replay of a rejected event is still a replay


async def test_unsupported_type_is_acknowledged_and_ignored(ctx):
    c, _, order_id, db = ctx
    raw = event(order_id, type_="payment.refunded")
    r = await post(c, raw, sign(raw))
    assert r.status_code == 200 and r.json()["result"] == "ignored"
    assert (await order_row(db, order_id)).payment_status == "PENDING"


async def test_second_payment_with_new_id_is_flagged_not_applied(ctx):
    c, _, order_id, db = ctx
    first = event(order_id)
    await post(c, first, sign(first))
    second = event(order_id)  # new event id, same order
    r = await post(c, second, sign(second))
    assert r.status_code == 200
    assert r.json() == {"result": "duplicate_payment", "refund_required": True, "order_id": order_id}
    assert await payment_count(db, order_id) == 1
    assert await payment_count(db, order_id, "refund_required") == 1


async def test_payment_after_cancellation_requires_refund(ctx):
    c, actors, order_id, db = ctx
    await c.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED"},
        headers={"Authorization": f"Bearer {actors['customers'][0]['token']}"},
    )
    raw = event(order_id)
    r = await post(c, raw, sign(raw))
    assert r.status_code == 200 and r.json()["result"] == "refund_required"
    row = await order_row(db, order_id)
    assert row.status == "CANCELLED" and row.payment_status == "PENDING"


async def test_auto_accept_flag_moves_order_to_accepted(db, redis_client):
    async for c in client_for(create_app(make_settings(eval_enabled=True, auto_accept_on_payment=True))):
        actors = (
            await c.post("/api/eval/actors", json={"restaurants": 1, "customers": 1, "near": NEAR})
        ).json()
        order_id = (
            await c.post(
                "/api/orders",
                json={"restaurant_id": actors["restaurants"][0]["id"], "items": ITEMS, "delivery": NEAR},
                headers={
                    "Authorization": f"Bearer {actors['customers'][0]['token']}",
                    "Idempotency-Key": "a1",
                },
            )
        ).json()["id"]
        raw = event(order_id)
        assert (await post(c, raw, sign(raw))).status_code == 200
    row = await order_row(db, order_id)
    assert row.status == "ACCEPTED" and row.payment_status == "PAID"


def test_header_parser_unit():
    h = parse_header("t=1700000000, v1=ABCDEF, v1=123")
    assert h.timestamp == 1700000000 and h.signatures == ("abcdef", "123")
