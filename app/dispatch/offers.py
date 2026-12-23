"""Rider actions on offers: list, accept, reject (CLAUDE.md section 3 rules 2-6).

Accept and reject are short HTTP transactions. They never search for riders: a reject only ENQUEUES a
dispatch job (rule 7). Locks: order -> offer -> ONE rider -> (job enqueue). Clock read after the locks.
"""

import uuid
from datetime import datetime
from typing import Any

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.core.errors import ApiError, InvariantViolation
from app.core.events import append_event
from app.core.tx import must_affect_one
from app.dispatch.service import enqueue_dispatch, next_event_seq, release_reservation

log = structlog.get_logger(__name__)


async def list_offers(engine: AsyncEngine, rider_id: uuid.UUID) -> list[dict[str, Any]]:
    """The rider's OPEN offers (PENDING and not yet expired), oldest first, with pickup and drop-off."""
    async with engine.connect() as conn:
        rows = await conn.execute(
            text(
                """
                SELECT o.id AS offer_id, o.order_id, o.status, o.attempt, o.distance_m, o.created_at,
                       o.expires_at,
                       GREATEST(extract(epoch FROM o.expires_at - clock_timestamp()), 0)
                           AS expires_in_seconds,
                       ord.total, ord.currency,
                       r.id AS restaurant_id, r.name AS restaurant_name,
                       r.lat AS pickup_lat, r.lng AS pickup_lng,
                       ord.delivery_lat, ord.delivery_lng
                FROM dispatch_offers AS o
                JOIN orders AS ord ON ord.id = o.order_id
                JOIN restaurants AS r ON r.id = ord.restaurant_id
                WHERE o.rider_id = :rider AND o.status = 'PENDING' AND o.expires_at > clock_timestamp()
                ORDER BY o.created_at
                """
            ),
            {"rider": rider_id},
        )
        return [
            {
                "offer_id": r.offer_id,
                "order_id": r.order_id,
                "status": r.status,
                "attempt": r.attempt,
                "distance_m": r.distance_m,
                "created_at": r.created_at,
                "expires_at": r.expires_at,
                "expires_in_seconds": round(float(r.expires_in_seconds), 3),
                "total": r.total,
                "currency": r.currency,
                "pickup": {
                    "restaurant_id": r.restaurant_id,
                    "name": r.restaurant_name,
                    "lat": r.pickup_lat,
                    "lng": r.pickup_lng,
                },
                "dropoff": {"lat": r.delivery_lat, "lng": r.delivery_lng},
            }
            for r in rows
        ]


async def _lock_offer(
    conn: AsyncConnection, rider_id: uuid.UUID, offer_id: uuid.UUID
) -> tuple[Any, Any, datetime]:
    """Lock order then offer (global order), then read the clock. 404 unless the offer is this rider's."""
    found = (
        await conn.execute(
            text("SELECT order_id, rider_id FROM dispatch_offers WHERE id = :id"), {"id": offer_id}
        )
    ).first()
    if found is None or found.rider_id != rider_id:
        raise ApiError(404, "OFFER_NOT_FOUND", "Offer not found")
    order = (
        await conn.execute(
            text("SELECT id, status, rider_id FROM orders WHERE id = :id FOR UPDATE"), {"id": found.order_id}
        )
    ).one()
    offer = (
        await conn.execute(
            text(
                "SELECT id, order_id, rider_id, status, expires_at, responded_at "
                "FROM dispatch_offers WHERE id = :id FOR UPDATE"
            ),
            {"id": offer_id},
        )
    ).one()
    t: datetime = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
    return order, offer, t


def _result(offer: Any, status: str, responded_at: datetime) -> dict[str, Any]:
    return {
        "offer_id": offer.id,
        "order_id": offer.order_id,
        "rider_id": offer.rider_id,
        "status": status,
        "responded_at": responded_at,
        "expires_at": offer.expires_at,
    }


def _closed_error(offer: Any, t: datetime) -> ApiError:
    if offer.status == "EXPIRED" or (offer.status == "PENDING" and t >= offer.expires_at):
        return ApiError(
            409,
            "OFFER_EXPIRED",
            "This offer has expired",
            {"expires_at": offer.expires_at.isoformat(), "checked_at": t.isoformat()},
        )
    return ApiError(
        409, "OFFER_NOT_PENDING", f"This offer is already {offer.status}", {"status": offer.status}
    )


async def accept_offer(engine: AsyncEngine, rider_id: uuid.UUID, offer_id: uuid.UUID) -> dict[str, Any]:
    """Accept wins iff the offer is PENDING and t < expires_at. Repeating a successful accept returns 200."""
    async with engine.begin() as conn:
        order, offer, t = await _lock_offer(conn, rider_id, offer_id)
        if offer.status == "ACCEPTED":
            return _result(offer, "ACCEPTED", offer.responded_at)  # idempotent retry by the same rider
        if offer.status != "PENDING" or t >= offer.expires_at:
            raise _closed_error(offer, t)
        if order.status != "READY" or order.rider_id is not None:
            # Cancel closes open offers in the same transaction, so this cannot happen if the code is right.
            raise InvariantViolation(
                "pending offer on an order that is not waiting", {"offer_id": str(offer_id)}
            )

        must_affect_one(
            await conn.execute(
                text(
                    "UPDATE dispatch_offers SET status = 'ACCEPTED', responded_at = :t "
                    "WHERE id = :id AND status = 'PENDING'"
                ),
                {"t": t, "id": offer_id},
            ),
            "dispatch_offers.accept",
            offer_id=str(offer_id),
        )
        # The reserved slot becomes real load: one atomic UPDATE, guarded by riders_capacity_ck.
        must_affect_one(
            await conn.execute(
                text(
                    "UPDATE riders SET reserved = reserved - 1, active_load = active_load + 1 "
                    "WHERE id = :id AND reserved > 0"
                ),
                {"id": rider_id},
            ),
            "riders.reserved_to_active",
            rider_id=str(rider_id),
        )
        must_affect_one(
            await conn.execute(
                text(
                    "UPDATE orders SET rider_id = :rider, updated_at = clock_timestamp() "
                    "WHERE id = :id AND rider_id IS NULL AND status = 'READY'"
                ),
                {"rider": rider_id, "id": order.id},
            ),
            "orders.assign_rider",
            order_id=str(order.id),
        )
        seq = await next_event_seq(conn, order.id)
        await append_event(
            conn, order.id, seq, "RIDER_ASSIGNED", {"offer_id": str(offer_id), "rider_id": str(rider_id)}
        )
    log.info("offer_accepted", order_id=str(order.id), rider_id=str(rider_id))
    return _result(offer, "ACCEPTED", t)


async def reject_offer(
    engine: AsyncEngine, rider_id: uuid.UUID, offer_id: uuid.UUID, reason: str | None
) -> dict[str, Any]:
    """Reject frees the slot at once and queues the next dispatch. Same expiry rule as accept."""
    async with engine.begin() as conn:
        order, offer, t = await _lock_offer(conn, rider_id, offer_id)
        if offer.status == "REJECTED":
            return _result(offer, "REJECTED", offer.responded_at)  # idempotent retry
        if offer.status != "PENDING" or t >= offer.expires_at:
            raise _closed_error(offer, t)
        must_affect_one(
            await conn.execute(
                text(
                    "UPDATE dispatch_offers SET status = 'REJECTED', responded_at = :t "
                    "WHERE id = :id AND status = 'PENDING'"
                ),
                {"t": t, "id": offer_id},
            ),
            "dispatch_offers.reject",
            offer_id=str(offer_id),
        )
        await release_reservation(conn, rider_id)
        seq = await next_event_seq(conn, order.id)
        await append_event(
            conn,
            order.id,
            seq,
            "OFFER_REJECTED",
            {"offer_id": str(offer_id), "rider_id": str(rider_id), "reason": reason},
        )
        await enqueue_dispatch(conn, order.id)  # the worker offers it to the next rider
    log.info("offer_rejected", order_id=str(order.id), rider_id=str(rider_id))
    return _result(offer, "REJECTED", t)


async def release_on_order_closed(conn: AsyncConnection, order: dict[str, Any], to: str) -> None:
    """Capacity bookkeeping when an order is DELIVERED or CANCELLED. Caller holds the order lock.

    CANCELLED: an open offer is cancelled and its reserved slot returned; an assigned rider's load drops.
    DELIVERED: the assigned rider's load drops.
    """
    order_id = order["id"]
    if to == "CANCELLED":
        open_offer = (
            await conn.execute(
                text(
                    "UPDATE dispatch_offers SET status = 'CANCELLED', responded_at = clock_timestamp() "
                    "WHERE order_id = :id AND status = 'PENDING' RETURNING id, rider_id"
                ),
                {"id": order_id},
            )
        ).first()
        if open_offer is not None:
            await release_reservation(conn, open_offer.rider_id)
            seq = await next_event_seq(conn, order_id)
            await append_event(
                conn,
                order_id,
                seq,
                "OFFER_CANCELLED",
                {
                    "offer_id": str(open_offer.id),
                    "rider_id": str(open_offer.rider_id),
                    "reason": "order cancelled",
                },
            )
    if to in ("CANCELLED", "DELIVERED") and order["rider_id"] is not None:
        must_affect_one(
            await conn.execute(
                text("UPDATE riders SET active_load = active_load - 1 WHERE id = :id AND active_load > 0"),
                {"id": order["rider_id"]},
            ),
            "riders.release_active_load",
            rider_id=str(order["rider_id"]),
        )


async def dispatch_summary(conn: AsyncConnection, order: dict[str, Any]) -> dict[str, Any]:
    """The derived `dispatch` object on order JSON (there is no ASSIGNED order status, by contract)."""
    latest = (
        await conn.execute(
            text(
                "SELECT id, rider_id, status, expires_at, count(*) OVER () AS attempts "
                "FROM dispatch_offers WHERE order_id = :id ORDER BY created_at DESC LIMIT 1"
            ),
            {"id": order["id"]},
        )
    ).first()
    assigned_at = (
        await conn.execute(
            text("SELECT responded_at FROM dispatch_offers WHERE order_id = :id AND status = 'ACCEPTED'"),
            {"id": order["id"]},
        )
    ).scalar_one_or_none()
    status = order["status"]
    if status == "CANCELLED":
        state = "CANCELLED"
    elif order["rider_id"] is not None:
        state = "ASSIGNED"
    elif status != "READY":
        state = "NOT_STARTED"
    elif latest is not None and latest.status == "PENDING":
        state = "OFFERED"
    else:
        state = "SEARCHING"
    current = None
    if latest is not None and latest.status == "PENDING":
        current = {"offer_id": latest.id, "rider_id": latest.rider_id, "expires_at": latest.expires_at}
    return {
        "state": state,
        "rider_id": order["rider_id"],
        "assigned_at": assigned_at,
        "attempts": latest.attempts if latest is not None else 0,
        "current_offer": current,
    }
