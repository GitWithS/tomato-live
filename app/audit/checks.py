"""Data audit: does the database still obey every dispatch rule? (CLAUDE.md section 3, ADR-0008)

Each check is a query that should return NO rows. It reads one consistent snapshot (REPEATABLE READ), so a
check never sees half of a transaction. Used by the race tests as the final judge and by
GET /api/admin/audit. Expected result in a healthy system: every count is 0.
"""

from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

LIVE = "('queued', 'running')"

# name -> (what a violation means, query returning the offending ids)
CHECKS: dict[str, tuple[str, str]] = {
    "rider_counters_match": (
        "riders.reserved must equal the rider's open offers; active_load must equal the orders they carry",
        """
        SELECT r.id::text FROM riders AS r
        WHERE r.reserved <> (SELECT count(*) FROM dispatch_offers AS o
                             WHERE o.rider_id = r.id AND o.status = 'PENDING')
           OR r.active_load <> (SELECT count(*) FROM orders AS x
                                WHERE x.rider_id = r.id AND x.status IN ('READY', 'PICKED_UP'))
        """,
    ),
    "rider_within_capacity": (
        "a rider may never hold more than their capacity",
        "SELECT id::text FROM riders "
        "WHERE active_load + reserved > capacity OR active_load < 0 OR reserved < 0",
    ),
    "assignment_matches_accepted_offer": (
        "orders.rider_id must be exactly the rider of the order's one ACCEPTED offer",
        """
        SELECT x.id::text FROM orders AS x
        LEFT JOIN dispatch_offers AS o ON o.order_id = x.id AND o.status = 'ACCEPTED'
        WHERE (x.rider_id IS NOT NULL OR o.id IS NOT NULL) AND o.rider_id IS DISTINCT FROM x.rider_id
        """,
    ),
    "one_accepted_offer_per_order": (
        "never two accepted offers for one order (also a unique index)",
        "SELECT order_id::text FROM dispatch_offers WHERE status = 'ACCEPTED' "
        "GROUP BY order_id HAVING count(*) > 1",
    ),
    "no_late_acceptance": (
        "an accepted offer was answered before it expired (also a CHECK constraint)",
        "SELECT id::text FROM dispatch_offers WHERE status = 'ACCEPTED' AND responded_at >= expires_at",
    ),
    "open_offer_has_timeout_job": (
        "every PENDING offer has a live offer_timeout job, so it can never stay open forever",
        f"""
        SELECT o.id::text FROM dispatch_offers AS o
        WHERE o.status = 'PENDING' AND NOT EXISTS (
            SELECT 1 FROM jobs AS j WHERE j.dedupe_key = 'offer_timeout:' || o.id AND j.status IN {LIVE})
        """,  # noqa: S608 - constant only
    ),
    "waiting_order_is_being_dispatched": (
        "a READY order without a rider has an open offer or a live dispatch job (nothing is stuck)",
        f"""
        SELECT x.id::text FROM orders AS x
        WHERE x.status = 'READY' AND x.rider_id IS NULL
          AND NOT EXISTS (SELECT 1 FROM dispatch_offers AS o WHERE o.order_id = x.id AND o.status = 'PENDING')
          AND NOT EXISTS (SELECT 1 FROM jobs AS j
                          WHERE j.dedupe_key = 'dispatch:' || x.id AND j.status IN {LIVE})
        """,  # noqa: S608 - constant only
    ),
    "event_log_gap_free": (
        "each order's events are numbered 1..event_seq with no gaps",
        """
        SELECT x.id::text FROM orders AS x
        LEFT JOIN (SELECT order_id, count(*) AS n, max(seq) AS m FROM order_events GROUP BY order_id) AS e
               ON e.order_id = x.id
        WHERE COALESCE(e.n, 0) <> x.event_seq OR COALESCE(e.m, 0) <> x.event_seq
        """,
    ),
}


async def run_audit(engine: AsyncEngine, *, examples: int = 5) -> dict[str, Any]:
    """Run every check on one snapshot. ok is True only if every check found nothing."""
    async with engine.connect() as conn:
        await conn.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        checked_at: datetime = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
        results: dict[str, Any] = {}
        for name, (meaning, query) in CHECKS.items():
            ids = list((await conn.execute(text(query))).scalars())
            results[name] = {"violations": len(ids), "examples": ids[:examples], "rule": meaning}
        counts = dict(
            (await conn.execute(text("SELECT status, count(*) FROM jobs GROUP BY status"))).tuples().all()
        )
        totals = (
            await conn.execute(
                text(
                    "SELECT (SELECT count(*) FROM orders), (SELECT count(*) FROM dispatch_offers), "
                    "(SELECT count(*) FROM riders)"
                )
            )
        ).one()
        await conn.rollback()
    return {
        "ok": all(r["violations"] == 0 for r in results.values()),
        "checked_at": checked_at,
        "checks": results,
        "totals": {"orders": totals[0], "offers": totals[1], "riders": totals[2]},
        "jobs": counts,  # informational: a 'dead' count above 0 deserves a look at jobs.last_error
    }
