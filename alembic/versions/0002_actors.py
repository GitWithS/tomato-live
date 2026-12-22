"""Actors: users, restaurants, riders (with the rider capacity invariant).

Revision ID: 0002_actors
Revises: 0001_baseline
Create Date: 2026-12-22
"""

from alembic import op

revision = "0002_actors"
down_revision = "0001_baseline"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE users (
            id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            role        text NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
            name        text NOT NULL,
            email       text UNIQUE,
            created_at  timestamptz NOT NULL DEFAULT clock_timestamp()
        )
        """
    )
    op.execute(
        """
        CREATE TABLE restaurants (
            id                uuid PRIMARY KEY REFERENCES users (id) ON DELETE CASCADE,
            name              text NOT NULL,
            lat               double precision NOT NULL CHECK (lat BETWEEN -90 AND 90),
            lng               double precision NOT NULL CHECK (lng BETWEEN -180 AND 180),
            avg_prep_seconds  integer NOT NULL DEFAULT 900 CHECK (avg_prep_seconds > 0),
            created_at        timestamptz NOT NULL DEFAULT clock_timestamp()
        )
        """
    )
    op.execute(
        """
        CREATE TABLE riders (
            id            uuid PRIMARY KEY REFERENCES users (id) ON DELETE CASCADE,
            capacity      smallint NOT NULL CHECK (capacity BETWEEN 1 AND 5),
            active_load   smallint NOT NULL DEFAULT 0,
            reserved      smallint NOT NULL DEFAULT 0,
            status        text NOT NULL DEFAULT 'OFFLINE' CHECK (status IN ('ONLINE', 'OFFLINE')),
            last_seen_at  timestamptz,
            created_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
            CONSTRAINT riders_capacity_ck
                CHECK (active_load >= 0 AND reserved >= 0 AND active_load + reserved <= capacity)
        )
        """
    )
    op.execute("CREATE INDEX riders_online_idx ON riders (last_seen_at) WHERE status = 'ONLINE'")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS riders")
    op.execute("DROP TABLE IF EXISTS restaurants")
    op.execute("DROP TABLE IF EXISTS users")
