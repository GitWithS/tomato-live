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


# One statement. `locked` takes the rider's row lock; `t` reads the time ONCE, and only from the locked row,
# so the time is read after the lock (CLAUDE.md rule 3). That one value `t.now` is used for last_seen_at
# and for the position. (last_lat, last_lng, position_at) is one observation, stored whole or not at all:
# all three use the SAME condition, `t.now` strictly later than the stored last_seen_at (or no ping ever
# recorded). Then GREATEST also writes `t.now`, so when this code stores a position, position_at equals
# last_seen_at (a ping of the previous release, after a rollback, may later move last_seen_at alone).
# If the clock is behind or equal (it stepped back, or two pings got the same microsecond), the previous
# observation - or NULL, for a rider without one yet, e.g. right after migration 0007 - is kept whole and
# never re-stamped. Same rule as Redis, whose version is the position's time in microseconds and which
# refuses an equal or older version (_SAVE_POSITION_LUA). Pings to one rider are serialised by the row
# lock, so a ping recorded earlier never overwrites one recorded later. The order is the order in which
# the SERVER records pings: the frozen ping contract has no device timestamp, so a ping delayed in transit
# cannot be told apart (ADR-0014). GREATEST: last_seen_at never moves backwards (it ignores a NULL).
_ACCEPT = "r.last_seen_at IS NULL OR t.now > r.last_seen_at"


def ping_sql(now_expression: str) -> str:
    """The ping statement. Production uses clock_timestamp(); only tests pass another time expression, to
    check the acceptance rule deterministically. Nothing else in the statement can vary."""
    return f"""
WITH locked AS (SELECT id FROM riders WHERE id = :id FOR UPDATE),
     t AS (SELECT {now_expression} AS now FROM locked)
UPDATE riders AS r SET
    status = 'ONLINE',
    last_seen_at = GREATEST(r.last_seen_at, t.now),
    last_lat = CASE WHEN {_ACCEPT} THEN :lat ELSE r.last_lat END,
    last_lng = CASE WHEN {_ACCEPT} THEN :lng ELSE r.last_lng END,
    position_at = CASE WHEN {_ACCEPT} THEN t.now ELSE r.position_at END
FROM t
WHERE r.id = :id
RETURNING r.last_seen_at, r.last_lat, r.last_lng, r.position_at,
          (extract(epoch FROM r.position_at) * 1000000)::bigint AS position_version
"""  # noqa: S608 - the only interpolated values are module constants / a test's fixed expression


_PING_SQL = ping_sql("clock_timestamp()")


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
    """A location ping: mark the rider ONLINE and record the position in Postgres (authority, ADR-0014),
    then copy to Redis what POSTGRES now holds - never the request's coordinates, which Postgres may have
    refused (clock behind or equal). No stored position yet: no GEO write. A refused ping still re-sends
    the stored observation, so a Redis that lost its data is rebuilt from Postgres.

    The Redis version is the POSITION's own time (position_at, integer microseconds), not last_seen_at:
    the two are equal for every position this code stores, but a ping of the previous release (after a
    rollback) moves last_seen_at without the position, and the version must identify the position it
    labels. Same unit and clock as the previous release's last_seen_at versions, so all compare correctly
    in _SAVE_POSITION_LUA (strictly newer wins)."""
    async with engine.begin() as conn:
        row = (await conn.execute(text(_PING_SQL), {"id": rider_id, "lat": lat, "lng": lng})).first()
    if row is None:
        raise ApiError(404, "RIDER_NOT_FOUND", "Rider not found")
    if row.position_at is not None:
        await save_position(redis, rider_id, row.last_lat, row.last_lng, row.position_version)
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
