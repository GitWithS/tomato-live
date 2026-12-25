"""The authorization boundary and snapshot for one support question (ADR-0012).

`bound_order()` opens ONE connection and ONE genuinely read-only REPEATABLE READ transaction (the audit's
technique), loads the order inside it and applies the same party rule as GET /api/orders/{id}. Only then
does it hand out a `BoundOrder`. Every tool takes a `BoundOrder` and nothing else: no tool has an order-id
parameter, so no tool can read a different order, and every fact comes from the same snapshot.
"""

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.auth.tokens import Principal
from app.core.errors import ApiError
from app.orders.state_machine import OrderFacts, is_party

LOAD_ORDER = text(
    "SELECT id, customer_id, restaurant_id, rider_id, status, payment_status, cancel_reason, "
    "created_at, accepted_at, ready_at, picked_up_at, delivered_at, cancelled_at, now() AS db_now "
    "FROM orders WHERE id = :id"
)


@dataclass(frozen=True)
class BoundOrder:
    conn: AsyncConnection  # inside the read-only REPEATABLE READ transaction
    order_id: uuid.UUID
    principal: Principal
    order: dict[str, Any]  # the order row, read in this snapshot
    now: datetime  # now(): the transaction's start time, the clock for every derived duration


@asynccontextmanager
async def bound_order(
    engine: AsyncEngine, order_id: uuid.UUID, principal: Principal
) -> AsyncIterator[BoundOrder]:
    async with engine.connect() as conn:
        try:
            # First statement of the transaction, so it applies to the whole of it (as in app/audit).
            await conn.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            row = (await conn.execute(LOAD_ORDER, {"id": order_id})).mappings().first()
            if row is None:
                raise ApiError(404, "ORDER_NOT_FOUND", "Order not found")
            facts = OrderFacts(
                status=row["status"],
                customer_id=row["customer_id"],
                restaurant_id=row["restaurant_id"],
                rider_id=row["rider_id"],
                payment_status=row["payment_status"],
            )
            if not is_party(facts, principal):
                raise ApiError(404, "ORDER_NOT_FOUND", "Order not found")  # same rule and answer as GET
            order = {k: v for k, v in row.items() if k != "db_now"}
            yield BoundOrder(
                conn=conn, order_id=order_id, principal=principal, order=order, now=row["db_now"]
            )
        finally:
            await conn.rollback()  # read-only: there is never anything to commit
