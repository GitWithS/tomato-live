"""Durable per-order event log (order_events). Always written in the same transaction as the state change.

`seq` is assigned from orders.event_seq while the order row is locked, so it is gap-free and in commit order.

Every append also queues a Postgres NOTIFY on ORDER_EVENTS_CHANNEL carrying ONLY the order id. Postgres
delivers a NOTIFY when (and only if) the transaction commits, so a listener can never be woken for an event
that was rolled back. The notification is just a wake-up: subscribers always read the events themselves
from order_events (app/tracking), which stays the only source of event data.
"""

import json
import uuid
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

ORDER_EVENTS_CHANNEL = "order_events"


async def append_event(
    conn: AsyncConnection, order_id: uuid.UUID, seq: int, event_type: str, payload: dict[str, Any]
) -> None:
    await conn.execute(
        text(
            "WITH e AS ("
            "  INSERT INTO order_events (order_id, seq, type, payload) "
            "  VALUES (:order_id, :seq, :type, CAST(:payload AS jsonb)) RETURNING order_id"
            ") "
            "SELECT pg_notify(:channel, e.order_id::text) FROM e"
        ),
        {
            "order_id": order_id,
            "seq": seq,
            "type": event_type,
            "payload": json.dumps(payload, default=str),
            "channel": ORDER_EVENTS_CHANNEL,
        },
    )
