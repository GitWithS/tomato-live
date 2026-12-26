"""The ETA model (ADR-0014): a PURE function of recorded facts, the current time and the settings.

No database, no clock of its own, no randomness: the same inputs always give the same estimate, so every
rule here is tested directly. Distances are straight lines times an assumed road factor, travelled at an
assumed speed; there is no traffic data and the result is never a guaranteed time.

Kinds (what the number means):
- "estimate": built from the ASSIGNED rider's latest recorded position (no older than the freshness limit).
- "earliest": an optimistic lower bound. Some leg is unknown (no rider yet, or no fresh position), so it
  assumes pickup can happen as soon as possible; the true arrival can only be later.
- "none":     no honest number exists; `reason` says why.
"""

import math
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal, Protocol

from app.eta.geo import haversine_m, valid_point

Kind = Literal["estimate", "earliest", "none"]


class EtaSettings(Protocol):
    eta_rider_speed_kmh: float
    eta_road_factor: float
    eta_position_max_age_seconds: float
    eta_prep_min_samples: int


@dataclass(frozen=True)
class EtaFacts:
    """Everything the model may use, as recorded in Postgres (one snapshot)."""

    order_status: str
    payment_status: str
    rider_assigned: bool
    restaurant: tuple[object, object]
    delivery: tuple[object, object]
    rider_position: tuple[object, object] | None
    rider_position_at: datetime | None
    accepted_at: datetime | None
    delivered_at: datetime | None
    cancelled_at: datetime | None
    prep_default_seconds: int
    prep_history_seconds: float | None  # median of the restaurant's recent OTHER orders, if any
    prep_history_samples: int


@dataclass(frozen=True)
class Leg:
    leg: Literal["rider_to_restaurant", "restaurant_to_customer", "rider_to_customer"]
    straight_line_m: float
    road_m: float
    seconds: int


@dataclass(frozen=True)
class Prep:
    basis: Literal["restaurant_history", "restaurant_default"]
    seconds: int
    samples: int
    overdue: bool


@dataclass(frozen=True)
class Eta:
    order_status: str
    kind: Kind
    estimated_arrival_at: datetime | None
    remaining_seconds: int | None
    reason: str | None
    computed_at: datetime
    rider_position_at: datetime | None
    rider_position_age_seconds: int | None
    estimated_ready_at: datetime | None
    prep: Prep | None
    legs: tuple[Leg, ...]
    finished_at: datetime | None


def make_leg(
    name: str, a: tuple[object, object], b: tuple[object, object], settings: EtaSettings
) -> Leg | None:
    """A travel leg, or None if either end is missing or invalid (never an exception, never a guess)."""
    if not (valid_point(*a) and valid_point(*b)):
        return None
    straight = haversine_m(float(a[0]), float(a[1]), float(b[0]), float(b[1]))  # type: ignore[arg-type]
    road = straight * settings.eta_road_factor
    metres_per_second = settings.eta_rider_speed_kmh * 1000.0 / 3600.0
    return Leg(name, straight, road, math.ceil(road / metres_per_second))  # type: ignore[arg-type]


def prep_estimate(facts: EtaFacts, now: datetime, settings: EtaSettings) -> tuple[Prep, datetime] | None:
    """Preparation time from the restaurant's own history when there is enough of it, else its default."""
    if facts.accepted_at is None:
        return None
    if facts.prep_history_seconds is not None and facts.prep_history_samples >= settings.eta_prep_min_samples:
        basis, seconds = "restaurant_history", math.ceil(facts.prep_history_seconds)
    else:
        basis, seconds = "restaurant_default", facts.prep_default_seconds
    ready_at = facts.accepted_at + timedelta(seconds=seconds)
    prep = Prep(basis, seconds, facts.prep_history_samples, overdue=now > ready_at)  # type: ignore[arg-type]
    return prep, ready_at


def compute_eta(facts: EtaFacts, now: datetime, settings: EtaSettings) -> Eta:
    status = facts.order_status

    position_at = facts.rider_position_at if facts.rider_assigned else None
    age = None if position_at is None else max(0, math.floor((now - position_at).total_seconds()))
    fresh = (
        facts.rider_assigned
        and facts.rider_position is not None
        and age is not None
        and age <= settings.eta_position_max_age_seconds
        and valid_point(*facts.rider_position)
    )

    def result(kind: Kind, reason: str | None, arrival: datetime | None = None, **extra: object) -> Eta:
        remaining = None if arrival is None else max(0, math.ceil((arrival - now).total_seconds()))
        fields: dict[str, object] = {
            "estimated_ready_at": None,
            "prep": None,
            "legs": (),
            "finished_at": None,
        } | extra
        return Eta(
            order_status=status,
            kind=kind,
            estimated_arrival_at=arrival,
            remaining_seconds=remaining,
            reason=reason,
            computed_at=now,
            rider_position_at=position_at,
            rider_position_age_seconds=age,
            **fields,  # type: ignore[arg-type]
        )

    if status == "DELIVERED":
        return result("none", "delivered", finished_at=facts.delivered_at)
    if status == "CANCELLED":
        return result("none", "cancelled", finished_at=facts.cancelled_at)
    if status == "PLACED":
        return result("none", "awaiting_payment" if facts.payment_status != "PAID" else "awaiting_restaurant")

    rider_to_restaurant = (
        make_leg("rider_to_restaurant", facts.rider_position, facts.restaurant, settings)  # type: ignore[arg-type]
        if fresh
        else None
    )
    no_rider_reason = "rider_position_unavailable" if facts.rider_assigned else "rider_not_assigned"

    if status == "PICKED_UP":
        if not fresh:
            return result("none", "rider_position_unavailable")
        leg = make_leg("rider_to_customer", facts.rider_position, facts.delivery, settings)  # type: ignore[arg-type]
        if leg is None:
            return result("none", "invalid_coordinates")
        return result("estimate", None, now + timedelta(seconds=leg.seconds), legs=(leg,))

    to_customer = make_leg("restaurant_to_customer", facts.restaurant, facts.delivery, settings)
    if to_customer is None:
        return result("none", "invalid_coordinates")

    if status == "READY":  # the food is ready: only travel remains
        if rider_to_restaurant is not None:
            arrival = now + timedelta(seconds=rider_to_restaurant.seconds + to_customer.seconds)
            return result("estimate", None, arrival, legs=(rider_to_restaurant, to_customer))
        return result(
            "earliest", no_rider_reason, now + timedelta(seconds=to_customer.seconds), legs=(to_customer,)
        )

    if status == "ACCEPTED":
        estimate = prep_estimate(facts, now, settings)
        if estimate is None:
            return result("none", "missing_timestamps")
        prep, ready_at = estimate
        if rider_to_restaurant is not None:  # dispatch starts at READY, so not seen today; handled anyway
            pickup = max(now + timedelta(seconds=rider_to_restaurant.seconds), ready_at)
            return result(
                "estimate",
                None,
                pickup + timedelta(seconds=to_customer.seconds),
                estimated_ready_at=ready_at,
                prep=prep,
                legs=(rider_to_restaurant, to_customer),
            )
        return result(
            "earliest",
            no_rider_reason,
            max(now, ready_at) + timedelta(seconds=to_customer.seconds),
            estimated_ready_at=ready_at,
            prep=prep,
            legs=(to_customer,),
        )

    return result("none", "unknown_status")  # a status this model does not know: no guess


def signature(eta: Eta) -> tuple[object, ...]:
    """What makes an ETA *structurally* different (used to avoid duplicate SSE frames). The position time is
    deliberately NOT part of it: a fresh ping alone must not produce a frame (ADR-0014)."""
    prep = None if eta.prep is None else (eta.prep.basis, eta.prep.overdue)
    return (eta.order_status, eta.kind, eta.reason, prep, tuple(leg.leg for leg in eta.legs))


def materially_changed(previous: Eta | None, current: Eta, min_change_seconds: float) -> bool:
    if previous is None or signature(previous) != signature(current):
        return True
    if previous.estimated_arrival_at is None or current.estimated_arrival_at is None:
        return False  # same signature: both None (an arrival appearing changes the kind)
    moved = abs((current.estimated_arrival_at - previous.estimated_arrival_at).total_seconds())
    return moved >= min_change_seconds
