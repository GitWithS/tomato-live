"""Order state machine: the ONLY legal transitions, who may perform each, and the guards.

Pure functions (no database), so every rule is unit-testable in isolation.
"""

from dataclasses import dataclass
from uuid import UUID

from app.auth.tokens import Principal
from app.core.errors import ApiError

PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED = (
    "PLACED",
    "ACCEPTED",
    "READY",
    "PICKED_UP",
    "DELIVERED",
    "CANCELLED",
)
STATUSES = (PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED)

# (from, to) -> roles allowed to perform it. Anything not listed is illegal.
TRANSITIONS: dict[tuple[str, str], frozenset[str]] = {
    (PLACED, ACCEPTED): frozenset({"restaurant", "admin"}),
    (ACCEPTED, READY): frozenset({"restaurant", "admin"}),
    (READY, PICKED_UP): frozenset({"rider", "admin"}),
    (PICKED_UP, DELIVERED): frozenset({"rider", "admin"}),
    (PLACED, CANCELLED): frozenset({"customer", "restaurant", "admin"}),
    (ACCEPTED, CANCELLED): frozenset({"restaurant", "admin"}),
    (READY, CANCELLED): frozenset({"admin"}),
}

TIMESTAMP_COLUMN = {
    ACCEPTED: "accepted_at",
    READY: "ready_at",
    PICKED_UP: "picked_up_at",
    DELIVERED: "delivered_at",
    CANCELLED: "cancelled_at",
}


@dataclass(frozen=True)
class OrderFacts:
    """The fields of an order that the rules need (read while the order row is locked)."""

    status: str
    customer_id: UUID
    restaurant_id: UUID
    rider_id: UUID | None
    payment_status: str


def allowed_next(status: str) -> list[str]:
    return [to for (frm, to) in TRANSITIONS if frm == status]


def is_party(order: OrderFacts, principal: Principal) -> bool:
    """Is the caller involved in this order (and therefore allowed to see it)?"""
    if principal.role == "admin":
        return True
    if principal.role == "customer":
        return principal.id == order.customer_id
    if principal.role == "restaurant":
        return principal.id == order.restaurant_id
    if principal.role == "rider":
        return order.rider_id is not None and principal.id == order.rider_id
    return False


def check_transition(order: OrderFacts, to: str, principal: Principal) -> None:
    """Raise ApiError unless `principal` may move `order` to `to` right now."""
    if (order.status, to) not in TRANSITIONS:
        raise ApiError(
            409,
            "ILLEGAL_TRANSITION",
            f"Cannot change order from {order.status} to {to}",
            {"from": order.status, "to": to, "allowed": allowed_next(order.status)},
        )
    roles = TRANSITIONS[(order.status, to)]
    if principal.role not in roles or not is_party(order, principal):
        raise ApiError(
            403,
            "FORBIDDEN",
            "You may not perform this transition on this order",
            {"from": order.status, "to": to, "allowed_roles": sorted(roles)},
        )
    if to == ACCEPTED and order.payment_status != "PAID":
        raise ApiError(409, "PAYMENT_REQUIRED", "Order cannot be accepted before payment succeeds")
    if to == PICKED_UP and order.rider_id is None:
        raise ApiError(409, "RIDER_NOT_ASSIGNED", "Order has no assigned rider yet")
