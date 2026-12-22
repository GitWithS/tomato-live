"""Durable per-order event log (order_events). Always written in the same transaction as the state change.

`seq` is assigned from orders.event_seq while the order row is locked, so it is gap-free and in commit order.
"""

import json
import uuid
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection


async def append_event(
    conn: AsyncConnection, order_id: uuid.UUID, seq: int, event_type: str, payload: dict[str, Any]
) -> None:
    await conn.execute(
        text(
            "INSERT INTO order_events (order_id, seq, type, payload) "
            "VALUES (:order_id, :seq, :type, CAST(:payload AS jsonb))"
        ),
        {"order_id": order_id, "seq": seq, "type": event_type, "payload": json.dumps(payload, default=str)},
    )
