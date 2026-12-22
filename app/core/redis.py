"""Async Redis client. Redis is an accelerator only: nothing correctness-critical depends on it.

No automatic health-check PINGs: each command counts against Upstash's free monthly quota (ADR-0009).
"""

from redis.asyncio import Redis

from app.core.config import Settings


def create_redis(settings: Settings) -> Redis:
    return Redis.from_url(
        settings.redis_url,
        decode_responses=True,
        socket_connect_timeout=2,
        socket_timeout=2,
    )


async def ping(client: Redis) -> None:
    await client.ping()
