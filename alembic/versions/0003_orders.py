"""Orders, order items, idempotency keys and the per-order event log.

Revision ID: 0003_orders
Revises: 0002_actors
Create Date: 2026-12-22
"""

from alembic import op

revision = "0003_orders"
down_revision = "0002_actors"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE orders (
            id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            customer_id     uuid NOT NULL REFERENCES users (id),
            restaurant_id   uuid NOT NULL REFERENCES restaurants (id),
            status          text NOT NULL DEFAULT 'PLACED' CHECK (status IN
                                ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
            total           numeric(12, 2) NOT NULL CHECK (total > 0),
            currency        text NOT NULL DEFAULT 'INR',
            payment_status  text NOT NULL DEFAULT 'PENDING' CHECK (payment_status IN ('PENDING', 'PAID')),
            delivery_lat    double precision NOT NULL CHECK (delivery_lat BETWEEN -90 AND 90),
            delivery_lng    double precision NOT NULL CHECK (delivery_lng BETWEEN -180 AND 180),
            rider_id        uuid REFERENCES riders (id),
            event_seq       integer NOT NULL DEFAULT 0,
            cancel_reason   text,
            created_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
            updated_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
            accepted_at     timestamptz,
            ready_at        timestamptz,
            picked_up_at    timestamptz,
            delivered_at    timestamptz,
            cancelled_at    timestamptz
        )
        """
    )
    op.execute("CREATE INDEX orders_customer_idx ON orders (customer_id)")
    op.execute("CREATE INDEX orders_restaurant_idx ON orders (restaurant_id)")
    op.execute(
        "CREATE INDEX orders_rider_active_idx ON orders (rider_id) WHERE status IN ('READY', 'PICKED_UP')"
    )
    op.execute(
        """
        CREATE TABLE order_items (
            order_id    uuid NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
            line_no     smallint NOT NULL,
            name        text NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
            qty         integer NOT NULL CHECK (qty BETWEEN 1 AND 100),
            unit_price  numeric(12, 2) NOT NULL CHECK (unit_price > 0),
            PRIMARY KEY (order_id, line_no)
        )
        """
    )
    op.execute(
        """
        CREATE TABLE idempotency_keys (
            customer_id   uuid NOT NULL REFERENCES users (id) ON DELETE CASCADE,
            key           text NOT NULL CHECK (length(key) BETWEEN 1 AND 255),
            request_hash  text NOT NULL,
            order_id      uuid REFERENCES orders (id) ON DELETE CASCADE,
            status_code   smallint,
            response      jsonb,
            created_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (customer_id, key)
        )
        """
    )
    op.execute(
        """
        CREATE TABLE order_events (
            order_id    uuid NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
            seq         integer NOT NULL CHECK (seq > 0),
            type        text NOT NULL,
            payload     jsonb NOT NULL DEFAULT '{}'::jsonb,
            created_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (order_id, seq)
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS order_events")
    op.execute("DROP TABLE IF EXISTS idempotency_keys")
    op.execute("DROP TABLE IF EXISTS order_items")
    op.execute("DROP TABLE IF EXISTS orders")
