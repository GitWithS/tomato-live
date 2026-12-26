"""Rider position in Postgres (ADR-0014): the last recorded ping, for ETA estimates.

Backward-compatible: three NULLable columns without defaults and one index. Code that does not know them
(the previous release) keeps working on this schema, so a rollback needs no downgrade.

Revision ID: 0007_rider_position
Revises: 0006_dispatch
Create Date: 2026-12-25
"""

from alembic import op

revision = "0007_rider_position"
down_revision = "0006_dispatch"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE riders
            ADD COLUMN last_lat    double precision,
            ADD COLUMN last_lng    double precision,
            ADD COLUMN position_at timestamptz
        """
    )
    # One observation: either all three are set or none is; coordinates always in range.
    op.execute(
        """
        ALTER TABLE riders ADD CONSTRAINT riders_position_ck CHECK (
            (last_lat IS NULL) = (last_lng IS NULL)
            AND (last_lat IS NULL) = (position_at IS NULL)
            AND (last_lat IS NULL OR (last_lat BETWEEN -90 AND 90 AND last_lng BETWEEN -180 AND 180))
        )
        """
    )
    # The preparation-time history of a restaurant (newest READY orders first).
    op.execute(
        "CREATE INDEX orders_restaurant_prep_idx ON orders (restaurant_id, ready_at DESC) "
        "WHERE ready_at IS NOT NULL AND accepted_at IS NOT NULL"
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS orders_restaurant_prep_idx")
    op.execute("ALTER TABLE riders DROP CONSTRAINT IF EXISTS riders_position_ck")
    op.execute(
        "ALTER TABLE riders DROP COLUMN IF EXISTS position_at, "
        "DROP COLUMN IF EXISTS last_lng, DROP COLUMN IF EXISTS last_lat"
    )
