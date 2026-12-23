"""Automatic dispatch (CLAUDE.md sections 3-4, ADR-0003/0004). Runs ONLY inside worker jobs, never in HTTP.

Life of an offer:
    order READY  -> dispatch_order job -> nearest eligible rider gets a 30 s PENDING offer (1 slot reserved)
    30 s pass    -> offer_timeout job  -> offer EXPIRED, slot released, dispatch_order job again
    (Milestone D: the rider accepts or rejects through the API)

Every function here runs inside the worker's transaction and takes locks in the global order:
    orders -> dispatch_offers -> ONE rider -> jobs (enqueue / completion, done last by the worker)
Clock rule: locks first, then clock_timestamp().
"""

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import structlog
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from app.core.errors import InvariantViolation
from app.core.events import append_event
from app.core.tx import must_affect_one
from app.jobs.queue import enqueue
from app.riders.presence import IS_ONLINE_SQL, POSITIONS_KEY

log = structlog.get_logger(__name__)

OFFER_TTL_SECONDS = 30
COOLDOWN_SECONDS = 120  # a rider whose offer for THIS order just closed is not asked again for 2 minutes
# Candidate search widens step by step: (radius km, how many nearest riders to look at).
SEARCH_RINGS: tuple[tuple[float, int], ...] = ((3.0, 32), (5.0, 128), (8.0, 512))
NO_RIDER_RETRY_SECONDS = 5.0


@dataclass(frozen=True)
class DispatchOutcome:
    status: str  # "offered" | "no_rider" | "not_needed"
    offer_id: uuid.UUID | None = None
    rider_id: uuid.UUID | None = None
    reason: str | None = None


async def next_event_seq(conn: AsyncConnection, order_id: uuid.UUID) -> int:
    """Next gap-free event number for the order. Caller must already hold the order row lock."""
    return (
        await conn.execute(
            text(
                "UPDATE orders SET event_seq = event_seq + 1, updated_at = clock_timestamp() "
                "WHERE id = :id RETURNING event_seq"
            ),
            {"id": order_id},
        )
    ).scalar_one()


async def enqueue_dispatch(conn: AsyncConnection, order_id: uuid.UUID) -> int | None:
    """One live dispatch job per order (dedupe_key), so duplicate triggers never create duplicate work."""
    return await enqueue(
        conn, "dispatch_order", {"order_id": str(order_id)}, dedupe_key=f"dispatch:{order_id}"
    )


async def nearby_riders(
    redis: Redis, lat: float, lng: float, radius_km: float, count: int
) -> list[tuple[str, float]]:
    """Nearest riders by stored position: [(rider_id, metres)], closest first. Redis only suggests."""
    rows = await redis.geosearch(
        POSITIONS_KEY,
        longitude=lng,
        latitude=lat,
        radius=radius_km,
        unit="km",
        sort="ASC",
        count=count,
        withdist=True,
    )
    return [(member, float(dist) * 1000.0) for member, dist in rows]


async def _eligible(conn: AsyncConnection, order_id: uuid.UUID, rider_ids: list[str]) -> set[str]:
    """Quick filter (no locks) of the Redis candidates. The reservation below re-checks under the lock."""
    rows = await conn.execute(
        text(
            f"""
            SELECT id::text FROM riders
            WHERE id = ANY(CAST(:ids AS uuid[]))
              AND {IS_ONLINE_SQL}
              AND active_load + reserved < capacity
              AND NOT EXISTS (
                  SELECT 1 FROM dispatch_offers AS o
                  WHERE o.order_id = :order_id AND o.rider_id = riders.id
                    AND (o.status = 'PENDING'
                         OR o.responded_at > clock_timestamp() - interval '{COOLDOWN_SECONDS} seconds')
              )
            """  # noqa: S608 - only module constants are interpolated; values are bound parameters
        ),
        {"ids": rider_ids, "order_id": order_id},
    )
    return {r[0] for r in rows}


async def _reserve_slot(conn: AsyncConnection, rider_id: str) -> bool:
    """Atomically take one capacity slot. Locks ONE rider row and re-checks online + capacity after the lock.

    The riders_capacity_ck CHECK is the last line of defence: even a buggy caller can never over-fill.
    """
    row = (
        await conn.execute(
            text(
                "UPDATE riders SET reserved = reserved + 1 WHERE id = :id AND "  # noqa: S608 - constant only
                f"{IS_ONLINE_SQL} AND active_load + reserved < capacity RETURNING id"
            ),
            {"id": rider_id},
        )
    ).first()
    return row is not None


async def dispatch_order(conn: AsyncConnection, redis: Redis, order_id: uuid.UUID) -> DispatchOutcome:
    """Offer a READY, unassigned order to the nearest eligible rider. Idempotent: safe to run twice."""
    order = (
        await conn.execute(
            text(
                "SELECT o.status, o.rider_id, r.lat, r.lng FROM orders AS o "
                "JOIN restaurants AS r ON r.id = o.restaurant_id WHERE o.id = :id FOR UPDATE OF o"
            ),
            {"id": order_id},
        )
    ).first()
    if order is None or order.status != "READY" or order.rider_id is not None:
        return DispatchOutcome("not_needed", reason="order is not waiting for a rider")
    pending = (
        await conn.execute(
            text("SELECT id FROM dispatch_offers WHERE order_id = :id AND status = 'PENDING'"),
            {"id": order_id},
        )
    ).first()
    if pending is not None:
        return DispatchOutcome("not_needed", offer_id=pending.id, reason="an offer is already open")

    checked: set[str] = set()
    for radius_km, count in SEARCH_RINGS:
        try:
            candidates = await nearby_riders(redis, order.lat, order.lng, radius_km, count)
        except Exception as exc:  # noqa: BLE001 - Redis down: no candidates now, the job retries shortly
            log.warning("dispatch_candidates_unavailable", order_id=str(order_id), error=type(exc).__name__)
            return DispatchOutcome("no_rider", reason="rider positions unavailable")
        fresh = [(rid, dist) for rid, dist in candidates if rid not in checked]
        checked.update(rid for rid, _ in fresh)
        if not fresh:
            continue
        eligible = await _eligible(conn, order_id, [rid for rid, _ in fresh])
        for rider_id, distance_m in fresh:  # closest first
            if rider_id in eligible and await _reserve_slot(conn, rider_id):
                return await _create_offer(conn, order_id, uuid.UUID(rider_id), distance_m)
    return DispatchOutcome("no_rider", reason="no eligible rider nearby")


async def _create_offer(
    conn: AsyncConnection, order_id: uuid.UUID, rider_id: uuid.UUID, distance_m: float
) -> DispatchOutcome:
    offer = (
        await conn.execute(
            text(
                """
                INSERT INTO dispatch_offers (order_id, rider_id, attempt, distance_m, created_at, expires_at)
                SELECT :order_id, :rider_id,
                       (SELECT count(*) + 1 FROM dispatch_offers WHERE order_id = :order_id),
                       :distance, clock_timestamp(), clock_timestamp() + make_interval(secs => :ttl)
                RETURNING id, attempt, expires_at
                """
            ),
            {
                "order_id": order_id,
                "rider_id": rider_id,
                "distance": round(distance_m, 1),
                "ttl": OFFER_TTL_SECONDS,
            },
        )
    ).one()
    seq = await next_event_seq(conn, order_id)
    await append_event(
        conn,
        order_id,
        seq,
        "OFFER_CREATED",
        {
            "offer_id": str(offer.id),
            "rider_id": str(rider_id),
            "attempt": offer.attempt,
            "distance_m": round(distance_m, 1),
            "expires_at": offer.expires_at.isoformat(),
        },
    )
    # The timeout job is part of the same transaction: an offer can never exist without its expiry.
    await enqueue(
        conn,
        "offer_timeout",
        {"offer_id": str(offer.id), "order_id": str(order_id)},
        delay_seconds=OFFER_TTL_SECONDS,
        dedupe_key=f"offer_timeout:{offer.id}",
    )
    log.info("offer_created", order_id=str(order_id), rider_id=str(rider_id), attempt=offer.attempt)
    return DispatchOutcome("offered", offer_id=offer.id, rider_id=rider_id)


@dataclass(frozen=True)
class TimeoutOutcome:
    status: str  # "expired" | "too_early" | "already_closed"
    wait_seconds: float | None = None


async def expire_offer(conn: AsyncConnection, offer_id: uuid.UUID, order_id: uuid.UUID) -> TimeoutOutcome:
    """Timeout wins iff the offer is PENDING and t >= expires_at (t read AFTER the locks)."""
    await conn.execute(text("SELECT 1 FROM orders WHERE id = :id FOR UPDATE"), {"id": order_id})
    offer = (
        await conn.execute(
            text("SELECT rider_id, status, expires_at FROM dispatch_offers WHERE id = :id FOR UPDATE"),
            {"id": offer_id},
        )
    ).first()
    if offer is None or offer.status != "PENDING":
        return TimeoutOutcome("already_closed")
    t: datetime = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
    if t < offer.expires_at:
        return TimeoutOutcome("too_early", wait_seconds=(offer.expires_at - t).total_seconds())

    result = await conn.execute(
        text(
            "UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = :t "
            "WHERE id = :id AND status = 'PENDING'"
        ),
        {"t": t, "id": offer_id},
    )
    must_affect_one(result, "dispatch_offers.expire", offer_id=str(offer_id))
    await release_reservation(conn, offer.rider_id)
    seq = await next_event_seq(conn, order_id)
    await append_event(
        conn, order_id, seq, "OFFER_EXPIRED", {"offer_id": str(offer_id), "rider_id": str(offer.rider_id)}
    )
    # Try the next rider; the dispatch job re-checks that the order still needs one.
    await enqueue_dispatch(conn, order_id)
    log.info("offer_expired", order_id=str(order_id), rider_id=str(offer.rider_id))
    return TimeoutOutcome("expired")


async def release_reservation(conn: AsyncConnection, rider_id: Any) -> None:
    """Give back the slot an open offer was holding. Must succeed: a PENDING offer always holds one."""
    result = await conn.execute(
        text("UPDATE riders SET reserved = reserved - 1 WHERE id = :id AND reserved > 0"), {"id": rider_id}
    )
    if result.rowcount != 1:
        raise InvariantViolation("pending offer without a reserved slot", {"rider_id": str(rider_id)})
