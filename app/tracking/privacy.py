"""What each role may see of an order event's payload (ADR-0011).

Admins see the stored payload unchanged. Everyone else (the order's customer, its restaurant, its assigned
rider) sees only the fields listed here; an event type missing from the list is sent with an empty payload,
so a new event type can never leak data before someone decides what is public. The stored events are never
changed: this is a view.

Audit of every payload written today (app/orders, app/payments, app/dispatch):
  ORDER_PLACED       total                                     -> total (also on GET /api/orders/{id})
  PAYMENT_CONFIRMED  amount                                    -> amount (same figure as the order total)
  STATUS_CHANGED     from, to, by_role, reason                 -> from, to, by_role; reason is free text
                                                                  (anyone may type anything into it)
  OFFER_CREATED      offer_id, rider_id, attempt, distance_m,  -> attempt, expires_at ("finding a rider")
                     expires_at                                   rider_id/distance_m would reveal another
                                                                  rider and roughly where they were
  OFFER_REJECTED     offer_id, rider_id, reason                -> nothing (rider identity, rider's own words)
  OFFER_EXPIRED      offer_id, rider_id                        -> nothing
  OFFER_CANCELLED    offer_id, rider_id, reason                -> nothing
  RIDER_ASSIGNED     offer_id, rider_id                        -> rider_id (the rider delivering the order)
"""

from typing import Any

PUBLIC_FIELDS: dict[str, tuple[str, ...]] = {
    "ORDER_PLACED": ("total",),
    "PAYMENT_CONFIRMED": ("amount",),
    "STATUS_CHANGED": ("from", "to", "by_role"),
    "OFFER_CREATED": ("attempt", "expires_at"),
    "OFFER_REJECTED": (),
    "OFFER_EXPIRED": (),
    "OFFER_CANCELLED": (),
    "RIDER_ASSIGNED": ("rider_id",),
}


def visible_payload(role: str, event_type: str, payload: dict[str, Any]) -> dict[str, Any]:
    if role == "admin":
        return payload
    allowed = PUBLIC_FIELDS.get(event_type, ())
    return {k: payload[k] for k in allowed if k in payload}
