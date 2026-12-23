"""Rider location pings and presence on REAL Postgres and Redis: auth, validation, 60 s rule, races."""

import asyncio
import uuid

import pytest
from sqlalchemy import text

from app.auth.tokens import issue_token
from app.jobs.queue import enqueue_periodic
from app.jobs.worker import HANDLERS, JobContext, Worker
from app.main import create_app
from app.riders import jobs as rider_jobs  # noqa: F401 - registers the presence_sweep handler
from app.riders.presence import (
    IS_ONLINE_SQL,
    POSITION_VERSIONS_KEY,
    POSITIONS_KEY,
    record_ping,
    save_position,
    sweep_offline,
)
from tests.conftest import client_for, make_settings

NEAR = {"lat": 12.9716, "lng": 77.5946}
SETTINGS = make_settings(eval_enabled=True)


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
async def api(db, redis_client):
    """A client plus two riders and one customer created through the evaluator hook."""
    async for c in client_for(create_app(SETTINGS)):
        actors = (
            await c.post(
                "/api/eval/actors", json={"riders": 2, "restaurants": 0, "customers": 1, "near": NEAR}
            )
        ).json()
        yield c, actors, db, redis_client


async def rider_row(db, rider_id: str) -> dict:
    async with db.connect() as conn:
        row = await conn.execute(
            text("SELECT status, last_seen_at FROM riders WHERE id = :id"), {"id": rider_id}
        )
        return dict(row.mappings().one())


async def last_seen_ago(db, rider_id: str, seconds: float) -> None:
    async with db.begin() as conn:
        await conn.execute(
            text(
                "UPDATE riders SET last_seen_at = clock_timestamp() - :s * interval '1 second' WHERE id = :id"
            ),
            {"s": seconds, "id": rider_id},
        )


async def ping(c, rider: dict, lat: float = 12.975, lng: float = 77.60):
    return await c.post(
        f"/api/riders/{rider['id']}/location", json={"lat": lat, "lng": lng}, headers=auth(rider["token"])
    )


# ---------- the endpoint ----------


async def test_ping_marks_rider_online_and_stores_position(api):
    c, actors, db, redis = api
    rider = actors["riders"][0]
    async with db.begin() as conn:
        await conn.execute(text("UPDATE riders SET status = 'OFFLINE' WHERE id = :id"), {"id": rider["id"]})
    r = await ping(c, rider, 12.9800, 77.6100)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["rider_id"] == rider["id"] and body["status"] == "ONLINE" and body["last_seen_at"]
    assert (await rider_row(db, rider["id"]))["status"] == "ONLINE"
    [(lng, lat)] = await redis.geopos(POSITIONS_KEY, rider["id"])
    assert abs(lat - 12.98) < 1e-5 and abs(lng - 77.61) < 1e-5


async def test_last_seen_moves_forward_with_each_ping(api):
    c, actors, db, _ = api
    rider = actors["riders"][0]
    await last_seen_ago(db, rider["id"], 30)
    before = (await rider_row(db, rider["id"]))["last_seen_at"]
    await ping(c, rider)
    assert (await rider_row(db, rider["id"]))["last_seen_at"] > before


@pytest.mark.parametrize(
    "body",
    [
        {"latitude": 12.97, "longitude": 77.59},
        {"lat": 12.97, "lon": 77.59},
        {"location": {"lat": 12.97, "lng": 77.59}},
        {"lat": 12.97, "lng": 77.59, "speed": 4.2, "heading": 90},
    ],
)
async def test_lenient_field_names_are_accepted(api, body):
    c, actors, _, _ = api
    rider = actors["riders"][0]
    r = await c.post(f"/api/riders/{rider['id']}/location", json=body, headers=auth(rider["token"]))
    assert r.status_code == 200, r.text


@pytest.mark.parametrize(
    "body",
    [
        {"lat": 91, "lng": 77.59},
        {"lat": 86, "lng": 77.59},  # outside what Redis GEO can store
        {"lat": 12.97, "lng": 181},
        {"lat": 12.97},
        {"lat": "north", "lng": 77.59},
        {},
    ],
)
async def test_invalid_coordinates_are_rejected(api, body):
    c, actors, _, _ = api
    rider = actors["riders"][0]
    r = await c.post(f"/api/riders/{rider['id']}/location", json=body, headers=auth(rider["token"]))
    assert r.status_code == 422 and r.json()["error"]["code"] == "VALIDATION_ERROR"


async def test_rider_cannot_report_another_riders_location(api):
    c, actors, _, _ = api
    me, other = actors["riders"]
    r = await c.post(
        f"/api/riders/{other['id']}/location", json={"lat": 1, "lng": 1}, headers=auth(me["token"])
    )
    assert r.status_code == 403 and r.json()["error"]["code"] == "FORBIDDEN"


async def test_only_riders_may_ping(api):
    c, actors, _, _ = api
    rider, customer = actors["riders"][0], actors["customers"][0]
    r = await c.post(
        f"/api/riders/{rider['id']}/location", json={"lat": 1, "lng": 1}, headers=auth(customer["token"])
    )
    assert r.status_code == 403
    r = await c.post(f"/api/riders/{rider['id']}/location", json={"lat": 1, "lng": 1})
    assert r.status_code == 401


async def test_unknown_rider_is_404(api):
    c, _, _, _ = api
    ghost = uuid.uuid4()
    token = issue_token(
        ghost, "rider", secret=SETTINGS.jwt_secret, issuer=SETTINGS.jwt_issuer, ttl_seconds=60
    )
    r = await c.post(f"/api/riders/{ghost}/location", json={"lat": 1, "lng": 1}, headers=auth(token))
    assert r.status_code == 404 and r.json()["error"]["code"] == "RIDER_NOT_FOUND"


async def test_ping_still_records_presence_when_redis_is_down(db, redis_client):
    """Postgres is the authority: losing the accelerator must not lose presence."""
    async for c in client_for(create_app(SETTINGS)):
        actors = (await c.post("/api/eval/actors", json={"riders": 1, "near": NEAR})).json()
    rider = actors["riders"][0]
    await last_seen_ago(db, rider["id"], 30)
    async for c in client_for(create_app(make_settings(redis_url="redis://localhost:1/0"))):
        r = await ping(c, rider)
    assert r.status_code == 200
    assert (await rider_row(db, rider["id"]))["status"] == "ONLINE"


# ---------- out-of-order positions (Redis Lua script) ----------


async def test_older_position_never_overwrites_newer_one(redis_client):
    rider = uuid.uuid4()
    assert await save_position(redis_client, rider, 10.0, 70.0, version=2_000) is True
    assert await save_position(redis_client, rider, 20.0, 80.0, version=1_000) is False  # arrived late
    assert await save_position(redis_client, rider, 20.0, 80.0, version=2_000) is False  # duplicate
    [(lng, lat)] = await redis_client.geopos(POSITIONS_KEY, str(rider))
    assert abs(lat - 10.0) < 1e-5 and abs(lng - 70.0) < 1e-5
    assert await redis_client.hget(POSITION_VERSIONS_KEY, str(rider)) == "2000"


# ---------- the 60 second offline rule ----------


async def test_sweep_marks_silent_riders_offline_and_keeps_fresh_ones(api):
    _, actors, db, _ = api
    silent, fresh = (r["id"] for r in actors["riders"])
    await last_seen_ago(db, silent, 61)
    await last_seen_ago(db, fresh, 55)
    async with db.begin() as conn:
        swept = await sweep_offline(conn)
    assert [str(x) for x in swept] == [silent]
    assert (await rider_row(db, silent))["status"] == "OFFLINE"
    assert (await rider_row(db, fresh))["status"] == "ONLINE"


async def test_is_online_rule_matches_the_contract(api):
    """Dispatch will use IS_ONLINE_SQL: a rider silent for over 60 s is not online, even before a sweep."""
    _, actors, db, _ = api
    silent, fresh = (r["id"] for r in actors["riders"])
    await last_seen_ago(db, silent, 61)
    await last_seen_ago(db, fresh, 59)
    async with db.connect() as conn:
        online = (
            (await conn.execute(text(f"SELECT id::text FROM riders WHERE {IS_ONLINE_SQL}"))).scalars().all()
        )  # noqa: S608
    assert online == [fresh]


async def test_offline_sweep_keeps_the_position(api):
    _, actors, db, redis = api
    rider = actors["riders"][0]["id"]
    await last_seen_ago(db, rider, 120)
    async with db.begin() as conn:
        await sweep_offline(conn)
    assert (await redis.geopos(POSITIONS_KEY, rider))[0] is not None


async def test_offline_rider_comes_back_with_a_ping(api):
    c, actors, db, _ = api
    rider = actors["riders"][0]
    await last_seen_ago(db, rider["id"], 120)
    async with db.begin() as conn:
        await sweep_offline(conn)
    assert (await ping(c, rider)).status_code == 200
    assert (await rider_row(db, rider["id"]))["status"] == "ONLINE"


async def test_ping_racing_the_sweeper_always_ends_online(api, redis_client):
    """Whichever commits first, a rider who just pinged must end ONLINE (row lock + re-check after lock)."""
    _, actors, db, redis = api
    rider = actors["riders"][0]["id"]
    for _ in range(20):
        await last_seen_ago(db, rider, 61)

        async def sweep():
            async with db.begin() as conn:
                await sweep_offline(conn)

        await asyncio.gather(record_ping(db, redis, uuid.UUID(rider), 12.97, 77.59), sweep())
        assert (await rider_row(db, rider))["status"] == "ONLINE"


# ---------- periodic scheduling through the worker ----------


async def test_periodic_job_is_enqueued_once_per_bucket_across_workers(db, redis_client):
    async with db.begin() as conn:
        first = await enqueue_periodic(conn, "presence_sweep", 3600)
        second = await enqueue_periodic(conn, "presence_sweep", 3600)  # another worker, same hour
    assert first is not None and second is None


async def test_worker_schedules_and_runs_the_presence_sweep(api):
    _, actors, db, redis = api
    rider = actors["riders"][0]["id"]
    await last_seen_ago(db, rider, 61)
    ctx = JobContext(engine=db, redis=redis, settings=SETTINGS)
    worker = Worker(ctx, HANDLERS, periodic={"presence_sweep": 3600})
    assert "presence_sweep" in HANDLERS
    assert await worker.schedule_periodic() == 1
    assert await worker.schedule_periodic() == 0  # same bucket: this worker doesn't even try again
    assert await worker.run_once() == 1
    assert (await rider_row(db, rider))["status"] == "OFFLINE"
