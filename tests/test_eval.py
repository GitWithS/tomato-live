"""POST /api/eval/actors: frozen contract shape, persistence, tokens, rider seeding."""

import math

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app.auth.tokens import verify_token
from app.main import create_app
from tests.conftest import client_for, make_settings

NEAR = {"lat": 12.9716, "lng": 77.5946}  # Bengaluru


def _haversine_m(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    r = 6_371_000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


async def test_disabled_by_default_returns_404(client):
    r = await client.post("/api/eval/actors", json={"riders": 1, "near": NEAR})
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "NOT_FOUND"


async def test_creates_actors_with_exact_contract_shape(db, redis_client):
    settings = make_settings(eval_enabled=True)
    body = {"riders": 5, "restaurants": 2, "customers": 3, "near": NEAR, "rider_capacity": 2}
    async for c in client_for(create_app(settings)):
        r = await c.post("/api/eval/actors", json=body)
    assert r.status_code == 200, r.text
    data = r.json()

    # Exact frozen shape: these keys and no others.
    assert set(data) == {"riders", "restaurants", "customers"}
    assert len(data["riders"]) == 5 and len(data["restaurants"]) == 2 and len(data["customers"]) == 3
    assert all(set(x) == {"id", "token", "capacity"} and x["capacity"] == 2 for x in data["riders"])
    assert all(set(x) == {"id", "token"} for x in data["restaurants"] + data["customers"])

    # Each token decodes to its own id and the right role.
    for group, role in (("riders", "rider"), ("restaurants", "restaurant"), ("customers", "customer")):
        for actor in data[group]:
            p = verify_token(actor["token"], secret=settings.jwt_secret, issuer=settings.jwt_issuer)
            assert str(p.id) == actor["id"] and p.role == role

    # Persisted: riders are ONLINE with free capacity; restaurants within 2 km of `near`.
    async with db.connect() as conn:
        riders = (
            await conn.execute(text("SELECT status, capacity, active_load, reserved FROM riders"))
        ).all()
        assert len(riders) == 5
        assert all(
            r.status == "ONLINE" and r.capacity == 2 and r.active_load == 0 and r.reserved == 0
            for r in riders
        )
        rests = (await conn.execute(text("SELECT lat, lng FROM restaurants"))).all()
        assert all(_haversine_m(NEAR["lat"], NEAR["lng"], x.lat, x.lng) <= 2_001 for x in rests)
        roles = dict((await conn.execute(text("SELECT role, count(*) FROM users GROUP BY role"))).all())
        assert roles == {"rider": 5, "restaurant": 2, "customer": 3}  # never an admin

    # Rider positions seeded in Redis GEO, findable by a radius search.
    found = await redis_client.geosearch(
        "riders:pos", longitude=NEAR["lng"], latitude=NEAR["lat"], radius=2.1, unit="km"
    )
    assert sorted(found) == sorted(x["id"] for x in data["riders"])


async def test_validation_rejects_bad_input(db):
    async for c in client_for(create_app(make_settings(eval_enabled=True))):
        r = await c.post("/api/eval/actors", json={"riders": 1, "near": NEAR, "rider_capacity": 0})
        assert r.status_code == 422
        r = await c.post("/api/eval/actors", json={"riders": 100_000, "near": NEAR})
        assert r.status_code == 422
        r = await c.post("/api/eval/actors", json={"riders": 1, "near": {"lat": 200, "lng": 0}})
        assert r.status_code == 422
        r = await c.post("/api/eval/actors", json={"riders": 1})
        assert r.status_code == 422


async def test_rider_capacity_invariant_enforced_by_database(db):
    """The CHECK constraint itself refuses an over-capacity rider, even if application code had a bug."""
    async for c in client_for(create_app(make_settings(eval_enabled=True))):
        r = await c.post("/api/eval/actors", json={"riders": 1, "near": NEAR, "rider_capacity": 2})
        rider_id = r.json()["riders"][0]["id"]
    async with db.connect() as conn:
        with pytest.raises(IntegrityError, match="riders_capacity_ck"):
            await conn.execute(
                text("UPDATE riders SET active_load = 2, reserved = 1 WHERE id = :id"), {"id": rider_id}
            )
