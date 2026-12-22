"""Baseline: enable pgcrypto (gen_random_uuid is built in since PG 13; kept explicit for clarity).

Revision ID: 0001_baseline
Revises:
Create Date: 2026-12-22
"""

from alembic import op

revision = "0001_baseline"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS pgcrypto")


def downgrade() -> None:
    op.execute("DROP EXTENSION IF EXISTS pgcrypto")
