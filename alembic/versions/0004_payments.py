"""Payments: received webhook events (replay protection) and recorded payments.

Revision ID: 0004_payments
Revises: 0003_orders
Create Date: 2026-12-22
"""

from alembic import op

revision = "0004_payments"
down_revision = "0003_orders"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE webhook_events (
            event_id     text PRIMARY KEY CHECK (length(event_id) BETWEEN 1 AND 255),
            type         text NOT NULL,
            order_id     uuid,
            amount       numeric(12, 2),
            outcome      text NOT NULL,
            signed_at    timestamptz NOT NULL,
            received_at  timestamptz NOT NULL DEFAULT clock_timestamp()
        )
        """
    )
    op.execute(
        """
        CREATE TABLE payments (
            id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            order_id    uuid NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
            event_id    text NOT NULL UNIQUE REFERENCES webhook_events (event_id),
            amount      numeric(12, 2) NOT NULL CHECK (amount > 0),
            status      text NOT NULL CHECK (status IN ('succeeded', 'refund_required')),
            created_at  timestamptz NOT NULL DEFAULT clock_timestamp()
        )
        """
    )
    # At most one successful payment per order, even if application code had a bug.
    op.execute(
        "CREATE UNIQUE INDEX payments_one_success_per_order ON payments (order_id) WHERE status = 'succeeded'"
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS payments")
    op.execute("DROP TABLE IF EXISTS webhook_events")
