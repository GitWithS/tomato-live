"""Shared helpers for dispatch and offer tests (the `world` fixture lives in conftest.py)."""

import uuid

from redis.asyncio import Redis
from sqlalchemy import text

from app.jobs.worker import HANDLERS, JobContext, Worker, load_handlers
from app.riders.presence import POSITIONS_KEY
from tests.conftest import DISPATCH_NEAR as NEAR

load_handlers()  # register dispatch_order, offer_timeout, presence_sweep

ITEMS = [{"name": "Idli", "qty": 2, "unit_price": 40.00}]


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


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
