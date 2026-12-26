"""Reads the ETA facts of one order from Postgres in ONE statement (one snapshot) and runs the model."""

import uuid
from dataclasses import asdict
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.auth.tokens import Principal
from app.core.config import Settings
from app.eta.model import Eta, EtaFacts, compute_eta
from app.eta.schemas import NOTES, AssumptionsOut, EtaOut
from app.orders.state_machine import OrderFacts, is_party

# Preparation history (ADR-0014): the restaurant's most recent OTHER orders that reached READY with valid
# timestamps (accepted_at and ready_at set, ready_at >= accepted_at), newest first, at most :history.
_FACTS_SQL = """
SELECT o.status, o.payment_status, o.customer_id, o.restaurant_id, o.rider_id,
       o.delivery_lat, o.delivery_lng, o.accepted_at, o.delivered_at, o.cancelled_at,
       r.lat AS restaurant_lat, r.lng AS restaurant_lng, r.avg_prep_seconds,
       rd.last_lat, rd.last_lng, rd.position_at,
       prep.median_seconds, prep.samples,
       clock_timestamp() AS now
FROM orders o
JOIN restaurants r ON r.id = o.restaurant_id
LEFT JOIN riders rd ON rd.id = o.rider_id
LEFT JOIN LATERAL (
    SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY s.seconds) AS median_seconds, count(*) AS samples
    FROM (
        SELECT extract(epoch FROM h.ready_at - h.accepted_at)::double precision AS seconds
        FROM orders h
        WHERE h.restaurant_id = o.restaurant_id AND h.id <> o.id
          AND h.accepted_at IS NOT NULL AND h.ready_at IS NOT NULL AND h.ready_at >= h.accepted_at
        ORDER BY h.ready_at DESC
        LIMIT :history
    ) s
) prep ON true
WHERE o.id = :id
"""


def facts_from_row(row: Any) -> EtaFacts:
    has_position = row.rider_id is not None and row.position_at is not None
    return EtaFacts(
        order_status=row.status,
        payment_status=row.payment_status,
        rider_assigned=row.rider_id is not None,
        restaurant=(row.restaurant_lat, row.restaurant_lng),
        delivery=(row.delivery_lat, row.delivery_lng),
        rider_position=(row.last_lat, row.last_lng) if has_position else None,
        rider_position_at=row.position_at if has_position else None,
        accepted_at=row.accepted_at,
        delivered_at=row.delivered_at,
        cancelled_at=row.cancelled_at,
        prep_default_seconds=row.avg_prep_seconds,
        prep_history_seconds=row.median_seconds,
        prep_history_samples=int(row.samples or 0),
    )


def to_out(order_id: uuid.UUID, eta: Eta, settings: Settings) -> EtaOut:
    body = asdict(eta)
    return EtaOut(
        order_id=order_id,
        **body,
        assumptions=AssumptionsOut(
            speed_kmh=settings.eta_rider_speed_kmh,
            road_factor=settings.eta_road_factor,
            position_max_age_seconds=settings.eta_position_max_age_seconds,
        ),
        note=NOTES[eta.kind],
    )


async def order_eta(
    engine: AsyncEngine, order_id: uuid.UUID, principal: Principal, settings: Settings
) -> tuple[Eta, EtaOut] | None:
    """None if the order does not exist or the caller is not a party to it (the router answers 404)."""
    async with engine.connect() as conn:
        row = (
            await conn.execute(text(_FACTS_SQL), {"id": order_id, "history": settings.eta_prep_history_size})
        ).first()
    if row is None:
        return None
    parties = OrderFacts(
        status=row.status,
        customer_id=row.customer_id,
        restaurant_id=row.restaurant_id,
        rider_id=row.rider_id,
        payment_status=row.payment_status,
    )
    if not is_party(parties, principal):
        return None
    eta = compute_eta(facts_from_row(row), row.now, settings)
    return eta, to_out(order_id, eta, settings)
