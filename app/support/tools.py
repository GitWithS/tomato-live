"""Read-only support tools (ADR-0006, ADR-0012). Each takes a BoundOrder and returns evidence items.

An evidence item is one fact with a stable id, its value, how it is displayed in an answer, its source, and
whether non-admins may see it (`public`). Derived facts (durations) say what they are derived from; the
clock is `db.now` (the transaction's now()), itself an evidence item, never the app server's clock.

Visibility mirrors ADR-0011 (app/tracking/privacy.py): other riders' ids, offer distances, offer ids and all
free text (cancel_reason, rejection reasons) are admin-only.
"""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy import text

from app.dispatch.offers import dispatch_summary
from app.support.context import BoundOrder
from app.tracking.privacy import visible_payload

STATUS_LABELS = {
    "PLACED": "placed",
    "ACCEPTED": "being prepared",
    "READY": "ready for pickup",
    "PICKED_UP": "out for delivery",
    "DELIVERED": "delivered",
    "CANCELLED": "cancelled",
}


@dataclass(frozen=True)
class Evidence:
    id: str
    value: Any
    source: str
    display: str | None = None  # how the value is written in an answer; None = never written
    public: bool = True  # False = admins only (dropped for everyone else before any answer is built)
    derived_from: tuple[str, ...] = field(default_factory=tuple)


def show_time(ts: datetime) -> str:
    return ts.strftime("%H:%M UTC")


def show_minutes(minutes: int) -> str:
    if minutes < 1:
        return "less than a minute"
    return f"about {minutes} minute" + ("" if minutes == 1 else "s")


def minutes_between(start: datetime, end: datetime) -> int:
    return max(0, int((end - start).total_seconds() // 60))


TIMESTAMPS = ("created_at", "accepted_at", "ready_at", "picked_up_at", "delivered_at", "cancelled_at")


async def get_order_status(b: BoundOrder) -> list[Evidence]:
    """The order row as read in this snapshot (no extra query)."""
    o = b.order
    items = [
        Evidence("order.status", o["status"], "orders.status", STATUS_LABELS[o["status"]]),
        Evidence("order.payment_status", o["payment_status"], "orders.payment_status"),
        Evidence("db.now", b.now, "now() (start of this read-only transaction)"),
    ]
    for col in TIMESTAMPS:
        if o[col] is not None:
            items.append(Evidence(f"order.{col}", o[col], f"orders.{col}", show_time(o[col])))
    if o["cancel_reason"]:
        items.append(
            Evidence(
                "order.cancel_reason",
                o["cancel_reason"],
                "orders.cancel_reason",
                o["cancel_reason"],
                public=False,
            )
        )
    age = minutes_between(o["created_at"], b.now)
    items.append(
        Evidence(
            "order.age_minutes",
            age,
            "db.now - orders.created_at",
            show_minutes(age),
            derived_from=("order.created_at", "db.now"),
        )
    )
    return items


async def get_order_tracking(b: BoundOrder) -> list[Evidence]:
    """Dispatch state (the same derivation as the order JSON's `dispatch` object) and the latest event."""
    summary = await dispatch_summary(b.conn, b.order)
    items = [
        Evidence(
            "dispatch.state",
            summary["state"],
            "derived like GET /api/orders/{id} dispatch.state",
            derived_from=("order.status",),
        )
    ]
    if summary["rider_id"] is not None:  # the ASSIGNED rider: public (RIDER_ASSIGNED is public in ADR-0011)
        items.append(Evidence("dispatch.rider_id", str(summary["rider_id"]), "orders.rider_id"))
    if summary["assigned_at"] is not None:
        items.append(
            Evidence(
                "dispatch.assigned_at",
                summary["assigned_at"],
                "dispatch_offers.responded_at (ACCEPTED)",
                show_time(summary["assigned_at"]),
            )
        )
    current = summary["current_offer"]
    if current is not None:
        items.append(
            Evidence(
                "dispatch.offer_expires_at",
                current["expires_at"],
                "dispatch_offers.expires_at (PENDING)",
                show_time(current["expires_at"]),
            )
        )
        # The rider an offer is open to is NOT the assigned rider: admin-only.
        items.append(
            Evidence(
                "dispatch.offered_rider_id",
                str(current["rider_id"]),
                "dispatch_offers.rider_id (PENDING)",
                public=False,
            )
        )
    last = (
        await b.conn.execute(
            text(
                "SELECT seq, type, created_at FROM order_events "
                "WHERE order_id = :id ORDER BY seq DESC LIMIT 1"
            ),
            {"id": b.order_id},
        )
    ).first()
    if last is not None:
        items.append(Evidence("events.last_type", last.type, "order_events.type (latest)"))
        items.append(Evidence("events.last_at", last.created_at, "order_events.created_at (latest)"))
    return items


async def get_dispatch_history(b: BoundOrder) -> list[Evidence]:
    """Every offer for this order: counts are public, rider ids/distances/reasons are admin-only."""
    rows = (
        (
            await b.conn.execute(
                text(
                    "SELECT id, rider_id, status, attempt, distance_m, created_at, expires_at, responded_at "
                    "FROM dispatch_offers WHERE order_id = :id ORDER BY created_at"
                ),
                {"id": b.order_id},
            )
        )
        .mappings()
        .all()
    )
    reasons = dict(
        (
            await b.conn.execute(
                text(
                    "SELECT payload->>'offer_id', payload->>'reason' FROM order_events "
                    "WHERE order_id = :id AND type = 'OFFER_REJECTED' AND payload ? 'reason'"
                ),
                {"id": b.order_id},
            )
        )
        .tuples()
        .all()
    )

    def count(status: str) -> int:
        return sum(1 for r in rows if r["status"] == status)

    attempts, declined, timed_out = len(rows), count("REJECTED"), count("EXPIRED")
    # Each offer's public view goes through the ADR-0011 allow-list (OFFER_CREATED: attempt, expires_at).
    public_offers = [
        visible_payload("customer", "OFFER_CREATED", {**dict(r), "expires_at": r["expires_at"].isoformat()})
        | {"status": r["status"]}
        for r in rows
    ]
    detail = [
        {
            "offer_id": str(r["id"]),
            "rider_id": str(r["rider_id"]),
            "status": r["status"],
            "attempt": r["attempt"],
            "distance_m": r["distance_m"],
            "created_at": r["created_at"].isoformat(),
            "responded_at": r["responded_at"].isoformat() if r["responded_at"] else None,
            "reason": reasons.get(str(r["id"])),
        }
        for r in rows
    ]
    items = [
        Evidence("dispatch.attempts", attempts, "count(dispatch_offers)", str(attempts)),
        Evidence(
            "dispatch.declined", declined, "count(dispatch_offers) WHERE status = REJECTED", str(declined)
        ),
        Evidence(
            "dispatch.timed_out", timed_out, "count(dispatch_offers) WHERE status = EXPIRED", str(timed_out)
        ),
        Evidence("dispatch.offers", public_offers, "dispatch_offers (ADR-0011 public view)"),
        Evidence("dispatch.offers_detail", detail, "dispatch_offers + OFFER_REJECTED reasons", public=False),
    ]
    o = b.order
    if o["status"] == "READY" and o["rider_id"] is None and o["ready_at"] is not None:
        waited = minutes_between(o["ready_at"], b.now)
        items.append(
            Evidence(
                "dispatch.searching_minutes",
                waited,
                "db.now - orders.ready_at",
                show_minutes(waited),
                derived_from=("order.ready_at", "db.now"),
            )
        )
    return items


TOOLS = {
    "get_order_status": get_order_status,
    "get_order_tracking": get_order_tracking,
    "get_dispatch_history": get_dispatch_history,
}
