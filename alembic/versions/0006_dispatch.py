"""Dispatch offers: the database makes double assignment and late acceptance impossible to store.

Revision ID: 0006_dispatch
Revises: 0005_jobs
Create Date: 2026-12-23
"""

from alembic import op

revision = "0006_dispatch"
down_revision = "0005_jobs"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE dispatch_offers (
            id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            order_id      uuid NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
            rider_id      uuid NOT NULL REFERENCES riders (id) ON DELETE CASCADE,
            status        text NOT NULL DEFAULT 'PENDING'
                              CHECK (status IN ('PENDING', 'ACCEPTED', 'REJECTED', 'EXPIRED', 'CANCELLED')),
            attempt       smallint NOT NULL CHECK (attempt >= 1),
            distance_m    double precision CHECK (distance_m >= 0),
            created_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
            expires_at    timestamptz NOT NULL,
            responded_at  timestamptz,
            CONSTRAINT offers_expiry_after_creation_ck CHECK (expires_at > created_at),
            -- An open offer has no response time; a closed one always has one.
            CONSTRAINT offers_responded_ck CHECK ((status = 'PENDING') = (responded_at IS NULL)),
            -- A late or timestamp-less acceptance cannot be stored (CLAUDE.md section 3 rule 5).
            CONSTRAINT offers_accept_in_time_ck
                CHECK (status <> 'ACCEPTED' OR (responded_at IS NOT NULL AND responded_at < expires_at))
        )
        """
    )
    # At most one open offer and at most one accepted offer per order: no double assignment, ever.
    op.execute(
        "CREATE UNIQUE INDEX offers_one_pending_per_order_uq ON dispatch_offers (order_id) "
        "WHERE status = 'PENDING'"
    )
    op.execute(
        "CREATE UNIQUE INDEX offers_one_accepted_per_order_uq ON dispatch_offers (order_id) "
        "WHERE status = 'ACCEPTED'"
    )
    op.execute("CREATE INDEX offers_order_idx ON dispatch_offers (order_id, created_at)")
    op.execute("CREATE INDEX offers_rider_pending_idx ON dispatch_offers (rider_id) WHERE status = 'PENDING'")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS dispatch_offers")
