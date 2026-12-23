"""Evaluator test hook: POST /api/eval/actors (frozen contract, CLAUDE.md section 1).

Creates riders, restaurants and customers near a point and returns a token for each.
Disabled (404) unless EVAL_ENABLED=true. It can never create admins.
Riders are seeded ONLINE with a position (DECISIONS ADR-0005 #5), so dispatch works
even if the evaluator's riders don't ping before their first order.
"""

import math
import random
import uuid

import structlog
from fastapi import APIRouter, Request
from pydantic import BaseModel, Field
from sqlalchemy import text

from app.auth.tokens import issue_token
from app.core.errors import ApiError
from app.riders.presence import POSITIONS_KEY as RIDER_POSITIONS_KEY

log = structlog.get_logger(__name__)
router = APIRouter(prefix="/api/eval", tags=["eval"])

SEED_RADIUS_M = 2000.0
METRES_PER_DEGREE_LAT = 111_320.0


class Near(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class ActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=1000)
    restaurants: int = Field(default=0, ge=0, le=500)
    customers: int = Field(default=0, ge=0, le=2000)
    near: Near
    rider_capacity: int = Field(default=2, ge=1, le=5)


class RiderOut(BaseModel):
    id: uuid.UUID
    token: str
    capacity: int


class ActorOut(BaseModel):
    id: uuid.UUID
    token: str


class ActorsResponse(BaseModel):
    riders: list[RiderOut]
    restaurants: list[ActorOut]
    customers: list[ActorOut]


def random_point_near(lat: float, lng: float, radius_m: float, rng: random.Random) -> tuple[float, float]:
    """Uniform random point inside a circle (sqrt keeps points from bunching at the centre)."""
    distance = radius_m * math.sqrt(rng.random())
    bearing = rng.uniform(0, 2 * math.pi)
    dlat = (distance * math.cos(bearing)) / METRES_PER_DEGREE_LAT
    dlng = (distance * math.sin(bearing)) / (METRES_PER_DEGREE_LAT * max(math.cos(math.radians(lat)), 0.01))
    return lat + dlat, lng + dlng


@router.post("/actors", response_model=ActorsResponse)
async def create_actors(body: ActorsRequest, request: Request) -> ActorsResponse:
    settings = request.app.state.settings
    if not settings.eval_enabled:
        raise ApiError(404, "NOT_FOUND", "Not Found")

    rng = random.Random()  # noqa: S311 - test data placement, not security
    users: list[dict] = []
    restaurants: list[dict] = []
    riders: list[dict] = []
    rider_positions: list[tuple[str, float, float]] = []

    for i in range(body.restaurants):
        rid = uuid.uuid4()
        lat, lng = random_point_near(body.near.lat, body.near.lng, SEED_RADIUS_M, rng)
        users.append({"id": rid, "role": "restaurant", "name": f"Eval Restaurant {i + 1}"})
        restaurants.append({"id": rid, "name": f"Eval Restaurant {i + 1}", "lat": lat, "lng": lng})

    for i in range(body.riders):
        rid = uuid.uuid4()
        lat, lng = random_point_near(body.near.lat, body.near.lng, SEED_RADIUS_M, rng)
        users.append({"id": rid, "role": "rider", "name": f"Eval Rider {i + 1}"})
        riders.append({"id": rid, "capacity": body.rider_capacity})
        rider_positions.append((str(rid), lat, lng))

    customer_ids = [uuid.uuid4() for _ in range(body.customers)]
    users.extend(
        {"id": cid, "role": "customer", "name": f"Eval Customer {n + 1}"}
        for n, cid in enumerate(customer_ids)
    )

    # One transaction: either every actor exists or none does.
    async with request.app.state.engine.begin() as conn:
        if users:
            await conn.execute(text("INSERT INTO users (id, role, name) VALUES (:id, :role, :name)"), users)
        if restaurants:
            await conn.execute(
                text("INSERT INTO restaurants (id, name, lat, lng) VALUES (:id, :name, :lat, :lng)"),
                restaurants,
            )
        if riders:
            await conn.execute(
                text(
                    "INSERT INTO riders (id, capacity, status, last_seen_at) "
                    "VALUES (:id, :capacity, 'ONLINE', clock_timestamp())"
                ),
                riders,
            )

    # Positions are an accelerator (Redis). One GEOADD for all riders keeps the free-tier command count low.
    if rider_positions:
        members: list[object] = []
        for rid, lat, lng in rider_positions:
            members.extend([lng, lat, rid])
        try:
            await request.app.state.redis.geoadd(RIDER_POSITIONS_KEY, members)
        except Exception as exc:  # noqa: BLE001 - riders still exist; their first ping will add the position
            log.error("eval_seed_positions_failed", error=type(exc).__name__, riders=len(rider_positions))

    def token(actor_id: uuid.UUID, role: str) -> str:
        return issue_token(
            actor_id,
            role,
            secret=settings.jwt_secret,
            issuer=settings.jwt_issuer,
            ttl_seconds=settings.jwt_ttl_seconds,
        )

    log.info(
        "eval_actors_created", riders=len(riders), restaurants=len(restaurants), customers=len(customer_ids)
    )
    return ActorsResponse(
        riders=[RiderOut(id=r["id"], token=token(r["id"], "rider"), capacity=r["capacity"]) for r in riders],
        restaurants=[ActorOut(id=r["id"], token=token(r["id"], "restaurant")) for r in restaurants],
        customers=[ActorOut(id=c, token=token(c, "customer")) for c in customer_ids],
    )
