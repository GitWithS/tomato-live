"""Data audit on REAL Postgres: clean after real flows, and every check fires when its rule is broken."""

import uuid

import pytest

from app.audit.checks import CHECKS, run_audit
from app.auth.tokens import issue_token
from tests.conftest import DISPATCH_SETTINGS as SETTINGS
from tests.dispatch_support import auth, offers, place, ready_order, run_jobs, sql

ADMIN = issue_token(
    uuid.uuid4(), "admin", secret=SETTINGS.jwt_secret, issuer=SETTINGS.jwt_issuer, ttl_seconds=600
)


def failing(report: dict) -> dict[str, int]:
    return {name: c["violations"] for name, c in report["checks"].items() if c["violations"]}


async def offered_order(world) -> tuple[uuid.UUID, dict, dict]:
    c, actors, db, redis, ctx = world
    rider = actors["riders"][0]
    await place(redis, rider["id"], 300)
    order_id = await ready_order(c, actors, db)
    await run_jobs(ctx)
    [offer] = await offers(db, order_id)
    return order_id, offer, rider


async def test_audit_is_clean_on_an_empty_database(db):
    report = await run_audit(db)
    assert report["ok"] is True and failing(report) == {}
    assert set(report["checks"]) == set(CHECKS)


async def test_audit_is_clean_through_a_whole_delivery(world):
    c, actors, db, _, _ = world
    order_id, offer, rider = await offered_order(world)
    assert (await run_audit(db))["ok"]  # offered: reserved 1, open offer with its timeout job
    r = await c.post(f"/api/riders/{rider['id']}/offers/{offer['id']}/accept", headers=auth(rider["token"]))
    assert r.status_code == 200
    assert (await run_audit(db))["ok"]  # assigned: active_load 1
    for status in ("PICKED_UP", "DELIVERED"):
        await c.post(f"/api/orders/{order_id}/status", json={"status": status}, headers=auth(rider["token"]))
    report = await run_audit(db)
    assert report["ok"] and report["totals"]["orders"] == 1


async def test_audit_is_clean_while_an_order_waits_for_a_rider(world):
    c, actors, db, *_ = world
    await ready_order(c, actors, db)  # no rider has a position: the dispatch job keeps waiting
    assert (await run_audit(db))["ok"]


@pytest.mark.parametrize(
    ("check", "corruption"),
    [
        ("rider_counters_match", "UPDATE riders SET reserved = 0"),  # the open offer still holds a slot
        ("open_offer_has_timeout_job", "DELETE FROM jobs WHERE kind = 'offer_timeout'"),
        ("event_log_gap_free", "DELETE FROM order_events WHERE type = 'OFFER_CREATED'"),
    ],
)
async def test_each_check_fires_when_its_rule_is_broken(world, check, corruption):
    """Break the data behind the application's back: the audit must notice."""
    _, _, db, *_ = world
    await offered_order(world)
    await sql(db, corruption)
    report = await run_audit(db)
    assert report["ok"] is False and check in failing(report)


async def test_assignment_without_accepted_offer_is_reported(world):
    _, _, db, *_ = world
    order_id, _, rider = await offered_order(world)
    await sql(db, "UPDATE orders SET rider_id = :r WHERE id = :id", r=rider["id"], id=order_id)
    assert "assignment_matches_accepted_offer" in failing(await run_audit(db))


async def test_stuck_ready_order_is_reported(world):
    c, actors, db, *_ = world
    order_id = await ready_order(c, actors, db)
    await sql(
        db, "UPDATE jobs SET status = 'dead', finished_at = clock_timestamp() WHERE kind = 'dispatch_order'"
    )
    report = await run_audit(db)
    assert failing(report) == {"waiting_order_is_being_dispatched": 1}
    assert report["checks"]["waiting_order_is_being_dispatched"]["examples"] == [str(order_id)]
    assert report["jobs"].get("dead") == 1


async def test_admin_endpoint(world):
    c, actors, *_ = world
    r = await c.get("/api/admin/audit", headers=auth(ADMIN))
    assert r.status_code == 200 and r.json()["ok"] is True
    rider = actors["riders"][0]
    assert (await c.get("/api/admin/audit", headers=auth(rider["token"]))).status_code == 403
    assert (await c.get("/api/admin/audit")).status_code == 401
