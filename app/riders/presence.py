"""Rider presence and positions (CLAUDE.md section 4, ADR-0003).

Postgres is the authority on WHO is online (riders.status, riders.last_seen_at). Redis only stores WHERE
riders are (GEO set), so dispatch can find nearby riders fast. If Redis loses everything, the next pings
rebuild it; no correctness decision ever depends on Redis.

Contract: a rider is considered offline after 60 seconds without a ping.
"""

import uuid
from dataclasses import dataclass
from datetime import datetime

import structlog
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.core.errors import ApiError

log = structlog.get_logger(__name__)

POSITIONS_KEY = "riders:pos"  # GEO set: member = rider id
POSITION_VERSIONS_KEY = "riders:pos_ver"  # hash: rider id -> version (microseconds) of the stored position
OFFLINE_AFTER_SECONDS = 60

# The ONE definition of "online". Dispatch (Milestone C) re-checks this under the rider's row lock, so a
# rider who stopped pinging is never offered an order, even if the sweeper has not run yet.
IS_ONLINE_SQL = (
    f"status = 'ONLINE' AND last_seen_at >= clock_timestamp() - interval '{OFFLINE_AFTER_SECONDS} seconds'"
)

# Store the position only if it is newer than the one already stored. Two pings can reach Redis in the
# opposite order to the one Postgres recorded them in; the script keeps the newer one. Atomic in Redis.
_SAVE_POSITION_LUA = """
local prev = redis.call('HGET', KEYS[2], ARGV[1])
if prev and tonumber(prev) >= tonumber(ARGV[4]) then
    return 0
end
redis.call('GEOADD', KEYS[1], ARGV[2], ARGV[3], ARGV[1])
redis.call('HSET', KEYS[2], ARGV[1], ARGV[4])
return 1
"""


@dataclass(frozen=True)
class PingResult:
    rider_id: uuid.UUID
    status: str
    last_seen_at: datetime


async def save_position(
    redis: Redis, rider_id: uuid.UUID, lat: float, lng: float, version: int
) -> bool | None:
    """True = stored, False = an equal or newer position was already stored, None = Redis unavailable."""
    try:
        stored = await redis.eval(  # type: ignore[misc] - redis-py's async stubs type eval loosely
            _SAVE_POSITION_LUA, 2, POSITIONS_KEY, POSITION_VERSIONS_KEY, str(rider_id), lng, lat, version
        )
        return bool(stored)
    except Exception as exc:  # noqa: BLE001 - presence is already recorded; the next ping retries Redis
        log.warning("rider_position_not_saved", rider_id=str(rider_id), error=type(exc).__name__)
        return None


async def record_ping(
    engine: AsyncEngine, redis: Redis, rider_id: uuid.UUID, lat: float, lng: float
) -> PingResult:
    """A location ping: mark the rider ONLINE in Postgres (authority), then store the position in Redis."""
    async with engine.begin() as conn:
        # The UPDATE takes the rider's row lock first; clock_timestamp() is read after it (CLAUDE.md rule 3).
        # GREATEST: last_seen_at never moves backwards (GREATEST ignores the NULL of a never-seen rider).
        row = (
            await conn.execute(
                text(
                    "UPDATE riders SET status = 'ONLINE', "
                    "last_seen_at = GREATEST(last_seen_at, clock_timestamp()) "
                    "WHERE id = :id "
                    "RETURNING last_seen_at, (extract(epoch FROM last_seen_at) * 1000000)::bigint AS version"
                ),
                {"id": rider_id},
            )
        ).first()
    if row is None:
        raise ApiError(404, "RIDER_NOT_FOUND", "Rider not found")
    await save_position(redis, rider_id, lat, lng, row.version)
    return PingResult(rider_id=rider_id, status="ONLINE", last_seen_at=row.last_seen_at)


async def sweep_offline(conn: AsyncConnection) -> list[uuid.UUID]:
    """Mark riders OFFLINE after 60 s without a ping. Runs inside a job's transaction.

    Rows are locked in id order with SKIP LOCKED: a rider being pinged or dispatched right now is skipped
    and caught by the next sweep, so the sweeper never waits and can never deadlock. The 60 s condition is
    checked again after the lock, so a ping that committed a moment earlier keeps the rider ONLINE.
    GEO positions are kept: an offline rider who pings again is immediately findable.
    """
    rows = await conn.execute(
        text(
            f"""
            WITH stale AS (
                SELECT id FROM riders
                WHERE status = 'ONLINE'
                  AND (last_seen_at IS NULL
                       OR last_seen_at < clock_timestamp() - interval '{OFFLINE_AFTER_SECONDS} seconds')
                ORDER BY id
                FOR UPDATE SKIP LOCKED
            )
            UPDATE riders AS r SET status = 'OFFLINE'
            FROM stale
            WHERE r.id = stale.id
              AND r.status = 'ONLINE'
              AND (r.last_seen_at IS NULL
                   OR r.last_seen_at < clock_timestamp() - interval '{OFFLINE_AFTER_SECONDS} seconds')
            RETURNING r.id
            """  # noqa: S608 - the only interpolated value is a module constant
        )
    )
    return [r.id for r in rows]
