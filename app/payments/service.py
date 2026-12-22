"""Payment webhook processing (CLAUDE.md sections 3 and 6; DECISIONS ADR-0005 #3-4, ADR-0007).

Order of checks: signature -> freshness -> parse/validate -> replay (event id) -> business rules.
Every event that passes validation is recorded in webhook_events in the SAME transaction as its effects,
so a replay of that id is rejected forever and its effects can never be applied twice.
"""

import json
import uuid
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.core.errors import ApiError, InvariantViolation
from app.core.events import append_event
from app.core.tx import must_affect_one

MAX_AMOUNT = Decimal("9999999999.99")
SUPPORTED_TYPES = ("payment.succeeded",)


@dataclass(frozen=True)
class WebhookEvent:
    event_id: str
    type: str
    order_id: uuid.UUID | None = None
    amount: Decimal | None = None


@dataclass
class Outcome:
    """What to send back. `error` set -> an error response (after the transaction has committed)."""

    status_code: int
    body: dict[str, Any] = field(default_factory=dict)
    error: ApiError | None = None


def _reject_constant(name: str) -> None:
    raise ValueError(f"{name} is not a valid JSON number here")


def _invalid(message: str, **details: object) -> ApiError:
    return ApiError(422, "VALIDATION_ERROR", message, dict(details))


def parse_event(raw_body: bytes) -> WebhookEvent:
    """Strict parsing. Money is read as Decimal straight from the JSON text (never via float)."""
    try:
        doc = json.loads(raw_body, parse_float=Decimal, parse_constant=_reject_constant)
    except (ValueError, UnicodeDecodeError) as exc:
        raise _invalid("Body is not valid JSON") from exc
    if not isinstance(doc, dict):
        raise _invalid("Body must be a JSON object")

    event_id, event_type = doc.get("id"), doc.get("type")
    if not isinstance(event_id, str) or not 1 <= len(event_id) <= 255:
        raise _invalid("id must be a non-empty string (max 255)", field="id")
    if not isinstance(event_type, str) or not event_type:
        raise _invalid("type must be a non-empty string", field="type")
    if event_type not in SUPPORTED_TYPES:
        return WebhookEvent(event_id=event_id, type=event_type)

    data = doc.get("data")
    if not isinstance(data, dict):
        raise _invalid("data must be an object", field="data")
    try:
        order_id = uuid.UUID(str(data.get("order_id")))
    except ValueError as exc:
        raise _invalid("data.order_id must be a UUID", field="data.order_id") from exc

    raw_amount = data.get("amount")
    # bool is a subclass of int in Python, so exclude it explicitly; strings are rejected too.
    if isinstance(raw_amount, bool) or not isinstance(raw_amount, int | Decimal):
        raise _invalid("data.amount must be a JSON number", field="data.amount")
    try:
        amount = Decimal(raw_amount)
    except InvalidOperation as exc:
        raise _invalid("data.amount is not a number", field="data.amount") from exc
    if not amount.is_finite() or amount <= 0 or amount > MAX_AMOUNT:
        raise _invalid("data.amount must be > 0 and within range", field="data.amount")
    exponent = amount.as_tuple().exponent
    if isinstance(exponent, int) and exponent < -2:
        raise _invalid("data.amount has more than 2 decimal places", field="data.amount")
    return WebhookEvent(event_id=event_id, type=event_type, order_id=order_id, amount=amount)


async def process(engine: AsyncEngine, event: WebhookEvent, signed_at: int, auto_accept: bool) -> Outcome:
    async with engine.begin() as conn:
        # 1. Replay protection. A concurrent duplicate waits here until the first transaction finishes.
        recorded = (
            await conn.execute(
                text(
                    "INSERT INTO webhook_events (event_id, type, order_id, amount, outcome, signed_at) "
                    "VALUES (:id, :type, :order_id, :amount, 'processing', to_timestamp(:signed_at)) "
                    "ON CONFLICT (event_id) DO NOTHING RETURNING 1"
                ),
                {
                    "id": event.event_id,
                    "type": event.type,
                    "order_id": event.order_id,
                    "amount": event.amount,
                    "signed_at": signed_at,
                },
            )
        ).first()
        if recorded is None:
            return Outcome(
                409,
                error=ApiError(
                    409,
                    "DUPLICATE_EVENT",
                    "This event id was already processed",
                    {"event_id": event.event_id},
                ),
            )

        outcome = await _apply(conn, event, auto_accept)

        label = outcome.error.code if outcome.error else outcome.body["result"]
        await conn.execute(
            text("UPDATE webhook_events SET outcome = :outcome WHERE event_id = :id"),
            {"outcome": label, "id": event.event_id},
        )
        return outcome


async def _apply(conn: AsyncConnection, event: WebhookEvent, auto_accept: bool) -> Outcome:
    if event.type not in SUPPORTED_TYPES:
        return Outcome(200, {"result": "ignored", "event_id": event.event_id})

    assert event.order_id is not None and event.amount is not None
    order = (
        (
            await conn.execute(
                text("SELECT id, status, total, payment_status FROM orders WHERE id = :id FOR UPDATE"),
                {"id": event.order_id},
            )
        )
        .mappings()
        .first()
    )
    if order is None:
        return Outcome(404, error=ApiError(404, "ORDER_NOT_FOUND", "No order with this order_id"))

    if event.amount != order["total"]:
        return Outcome(
            422,
            error=ApiError(
                422,
                "AMOUNT_MISMATCH",
                "Payment amount does not equal the order total",
                {"expected": str(order["total"]), "received": str(event.amount)},
            ),
        )

    async def record_payment(status: str) -> None:
        await conn.execute(
            text("INSERT INTO payments (order_id, event_id, amount, status) VALUES (:o, :e, :a, :s)"),
            {"o": event.order_id, "e": event.event_id, "a": event.amount, "s": status},
        )

    if order["status"] == "CANCELLED":
        await record_payment("refund_required")
        return Outcome(200, {"result": "refund_required", "order_id": str(event.order_id)})

    if order["payment_status"] == "PAID":
        await record_payment("refund_required")
        return Outcome(
            200, {"result": "duplicate_payment", "refund_required": True, "order_id": str(event.order_id)}
        )

    await record_payment("succeeded")
    seq = (
        await conn.execute(
            text(
                "UPDATE orders SET payment_status = 'PAID', updated_at = clock_timestamp(), "
                "event_seq = event_seq + 1 WHERE id = :id AND payment_status = 'PENDING' RETURNING event_seq"
            ),
            {"id": event.order_id},
        )
    ).scalar_one_or_none()
    if seq is None:
        raise InvariantViolation(
            "payment update affected 0 rows under lock", {"order_id": str(event.order_id)}
        )
    await append_event(conn, event.order_id, seq, "PAYMENT_CONFIRMED", {"amount": str(event.amount)})

    if auto_accept and order["status"] == "PLACED":
        result = await conn.execute(
            text(
                "UPDATE orders SET status = 'ACCEPTED', accepted_at = clock_timestamp(), "
                "updated_at = clock_timestamp(), event_seq = event_seq + 1 "
                "WHERE id = :id AND status = 'PLACED'"
            ),
            {"id": event.order_id},
        )
        must_affect_one(result, "orders.auto_accept", order_id=str(event.order_id))
        await append_event(
            conn,
            event.order_id,
            seq + 1,
            "STATUS_CHANGED",
            {"from": "PLACED", "to": "ACCEPTED", "by_role": "system"},
        )

    return Outcome(200, {"result": "paid", "order_id": str(event.order_id)})
