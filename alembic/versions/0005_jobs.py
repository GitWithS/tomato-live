"""Durable job queue (ADR-0002): jobs claimed with SKIP LOCKED and fenced by a lease token.

Revision ID: 0005_jobs
Revises: 0004_payments
Create Date: 2026-12-23
"""

from alembic import op

revision = "0005_jobs"
down_revision = "0004_payments"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE jobs (
            id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            kind              text NOT NULL CHECK (length(kind) BETWEEN 1 AND 64),
            payload           jsonb NOT NULL DEFAULT '{}'::jsonb,
            status            text NOT NULL DEFAULT 'queued'
                                  CHECK (status IN ('queued', 'running', 'done', 'dead')),
            run_at            timestamptz NOT NULL DEFAULT clock_timestamp(),
            attempts          smallint NOT NULL DEFAULT 0 CHECK (attempts >= 0),
            max_attempts      smallint NOT NULL DEFAULT 5 CHECK (max_attempts BETWEEN 1 AND 50),
            reschedules       integer NOT NULL DEFAULT 0 CHECK (reschedules >= 0),
            lease_token       uuid,
            lease_expires_at  timestamptz,
            locked_by         text,
            dedupe_key        text,
            singleton_key     text,
            last_error        text,
            created_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
            updated_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
            finished_at       timestamptz,
            -- A job has a lease exactly while it is running: no running job without a fence, no stale fence.
            CONSTRAINT jobs_lease_ck CHECK (
                (status = 'running') = (lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)
            )
        )
        """
    )
    # Live dedupe: at most one queued/running job per key (e.g. one dispatch job per order at a time).
    op.execute(
        "CREATE UNIQUE INDEX jobs_dedupe_live_uq ON jobs (dedupe_key) "
        "WHERE dedupe_key IS NOT NULL AND status IN ('queued', 'running')"
    )
    # Periodic jobs: one row per singleton key forever (the key includes the time bucket).
    op.execute("CREATE UNIQUE INDEX jobs_singleton_uq ON jobs (singleton_key)")
    # The two ways a job becomes claimable, each with its own small partial index.
    op.execute("CREATE INDEX jobs_due_idx ON jobs (run_at, id) WHERE status = 'queued'")
    op.execute("CREATE INDEX jobs_lease_idx ON jobs (lease_expires_at) WHERE status = 'running'")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS jobs")
