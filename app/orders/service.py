"""Order use cases. Every write follows CLAUDE.md section 3: lock the order row first, decide, write the
state change and its event in ONE transaction, and guard the UPDATE with must_affect_one()."""

import hashlib
import json
import uuid
from decimal import Decimal
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.auth.tokens import Principal
from app.core.errors import ApiError, InvariantViolation
from app.core.events import append_event
from app.core.tx import must_affect_one
from app.dispatch.offers import dispatch_summary, release_on_order_closed
from app.dispatch.service import enqueue_dispatch
from app.orders.schemas import CreateOrderRequest, OrderOut
from app.orders.state_machine import STATUSES, TIMESTAMP_COLUMN, OrderFacts, check_transition, is_party

MAX_TOTAL = Decimal("9999999999.99")  # NUMERIC(12, 2)

_ORDER_COLUMNS = (
    "id, status, total, currency, payment_status, customer_id, restaurant_id, rider_id, "
    "delivery_lat, delivery_lng, cancel_reason, created_at, updated_at"
)


def request_hash(body: CreateOrderRequest) -> str:
    """Hash of the *meaning* of the request: key order and aliases don't change it."""
    canonical = json.dumps(body.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


async def load_order(
    conn: AsyncConnection, order_id: uuid.UUID, *, lock: bool = False
) -> dict[str, Any] | None:
    # Column list and FOR UPDATE are code constants, never user input; values are bound parameters.
    sql = f"SELECT {_ORDER_COLUMNS} FROM orders WHERE id = :id" + (" FOR UPDATE" if lock else "")  # noqa: S608
    row = (await conn.execute(text(sql), {"id": order_id})).mappings().first()
    return dict(row) if row else None


async def to_out(conn: AsyncConnection, order: dict[str, Any]) -> OrderOut:
    items = (
        await conn.execute(
            text("SELECT name, qty, unit_price FROM order_items WHERE order_id = :id ORDER BY line_no"),
            {"id": order["id"]},
        )
    ).mappings()
    return OrderOut(
        **{k: v for k, v in order.items() if k not in ("delivery_lat", "delivery_lng")},
        items=[dict(i) for i in items],
        delivery={"lat": order["delivery_lat"], "lng": order["delivery_lng"]},
        dispatch=await dispatch_summary(conn, order),
    )


def _facts(order: dict[str, Any]) -> OrderFacts:
    return OrderFacts(
        status=order["status"],
        customer_id=order["customer_id"],
        restaurant_id=order["restaurant_id"],
        rider_id=order["rider_id"],
        payment_status=order["payment_status"],
    )


async def create_order(
    engine: AsyncEngine, principal: Principal, idem_key: str, body: CreateOrderRequest
) -> tuple[int, dict[str, Any], bool]:
    """Returns (status_code, response_json, replayed). Idempotent per (customer, Idempotency-Key)."""
    total = body.total()
    if total > MAX_TOTAL:
        raise ApiError(422, "TOTAL_TOO_LARGE", "Order total exceeds the maximum allowed amount")
    req_hash = request_hash(body)

    async with engine.begin() as conn:
        # A concurrent duplicate blocks on this unique key until the first transaction commits or rolls back.
        claimed = (
            await conn.execute(
                text(
                    "INSERT INTO idempotency_keys (customer_id, key, request_hash) VALUES (:c, :k, :h) "
                    "ON CONFLICT (customer_id, key) DO NOTHING RETURNING 1"
                ),
                {"c": principal.id, "k": idem_key, "h": req_hash},
            )
        ).first()

        if claimed is None:
            prior = (
                await conn.execute(
                    text(
                        "SELECT request_hash, status_code, response FROM idempotency_keys "
                        "WHERE customer_id = :c AND key = :k"
                    ),
                    {"c": principal.id, "k": idem_key},
                )
            ).one()
            if prior.request_hash != req_hash:
                raise ApiError(
                    422,
                    "IDEMPOTENCY_KEY_REUSED",
                    "This Idempotency-Key was already used with a different request body",
                )
            return prior.status_code, prior.response, True

        restaurant = (
            await conn.execute(text("SELECT 1 FROM restaurants WHERE id = :id"), {"id": body.restaurant_id})
        ).first()
        if restaurant is None:
            # Raising rolls back the whole transaction, including the idempotency claim above.
            raise ApiError(422, "UNKNOWN_RESTAURANT", "restaurant_id does not exist")

        order_id = uuid.uuid4()
        await conn.execute(
            text(
                "INSERT INTO orders (id, customer_id, restaurant_id, total, delivery_lat, delivery_lng, "
                "event_seq) VALUES (:id, :customer, :restaurant, :total, :lat, :lng, 1)"
            ),
            {
                "id": order_id,
                "customer": principal.id,
                "restaurant": body.restaurant_id,
                "total": total,
                "lat": body.delivery.lat,
                "lng": body.delivery.lng,
            },
        )
        await conn.execute(
            text(
                "INSERT INTO order_items (order_id, line_no, name, qty, unit_price) "
                "VALUES (:order_id, :line_no, :name, :qty, :unit_price)"
            ),
            [
                {"order_id": order_id, "line_no": n, "name": i.name, "qty": i.qty, "unit_price": i.unit_price}
                for n, i in enumerate(body.items, start=1)
            ],
        )
        await append_event(conn, order_id, 1, "ORDER_PLACED", {"total": str(total)})

        order = await load_order(conn, order_id)
        assert order is not None
        response = (await to_out(conn, order)).model_dump(mode="json")
        result = await conn.execute(
            text(
                "UPDATE idempotency_keys SET order_id = :o, status_code = 201, response = CAST(:r AS jsonb) "
                "WHERE customer_id = :c AND key = :k"
            ),
            {"o": order_id, "r": json.dumps(response), "c": principal.id, "k": idem_key},
        )
        must_affect_one(result, "idempotency_keys.store_response", order_id=str(order_id))
        return 201, response, False


async def get_order(engine: AsyncEngine, principal: Principal, order_id: uuid.UUID) -> OrderOut:
    async with engine.connect() as conn:
        order = await load_order(conn, order_id)
        # 404 (not 403) for orders you are not party to: don't reveal that the id exists.
        if order is None or not is_party(_facts(order), principal):
            raise ApiError(404, "ORDER_NOT_FOUND", "Order not found")
        return await to_out(conn, order)


async def change_status(
    engine: AsyncEngine, principal: Principal, order_id: uuid.UUID, to: str, reason: str | None
) -> OrderOut:
    to = to.strip().upper()
    if to not in STATUSES:
        raise ApiError(422, "UNKNOWN_STATUS", f"Unknown status {to!r}", {"allowed": list(STATUSES)})

    async with engine.begin() as conn:
        order = await load_order(conn, order_id, lock=True)  # lock order row FIRST (CLAUDE.md §3 rule 2)
        if order is None or not is_party(_facts(order), principal):
            raise ApiError(404, "ORDER_NOT_FOUND", "Order not found")
        check_transition(_facts(order), to, principal)

        new_seq = (
            await conn.execute(
                text(
                    # The column name comes from a fixed dict keyed by a validated status (no user input).
                    f"UPDATE orders SET status = :to, {TIMESTAMP_COLUMN[to]} = clock_timestamp(), "  # noqa: S608
                    "updated_at = clock_timestamp(), event_seq = event_seq + 1, "
                    "cancel_reason = COALESCE(:reason, cancel_reason) "
                    "WHERE id = :id AND status = :frm RETURNING event_seq"
                ),
                {
                    "to": to,
                    "reason": reason if to == "CANCELLED" else None,
                    "id": order_id,
                    "frm": order["status"],
                },
            )
        ).scalar_one_or_none()
        if new_seq is None:
            raise InvariantViolation(
                "order status update affected 0 rows under lock", {"order_id": str(order_id)}
            )

        await append_event(
            conn,
            order_id,
            new_seq,
            "STATUS_CHANGED",
            {"from": order["status"], "to": to, "by_role": principal.role, "reason": reason},
        )
        if to == "READY":
            # Same transaction as the status change: a READY order can never exist without its dispatch job.
            await enqueue_dispatch(conn, order_id)
        elif to in ("CANCELLED", "DELIVERED"):
            # Same transaction too: close any open offer and give the rider's capacity back.
            await release_on_order_closed(conn, order, to)

        updated = await load_order(conn, order_id)
        assert updated is not None
        return await to_out(conn, updated)
