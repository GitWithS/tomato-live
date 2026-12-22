"""Health endpoints.

/health/live  liveness: the process is up (no dependency calls). Use for the platform's restart probe.
/health       readiness: Postgres and Redis reachable. 200 when all ok, 503 when any dependency fails.
"""

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Literal

from fastapi import APIRouter, Request, Response
from pydantic import BaseModel

from app.core import db, redis

router = APIRouter(tags=["health"])


class DependencyCheck(BaseModel):
    ok: bool
    latency_ms: float | None = None
    error: str | None = None


class HealthResponse(BaseModel):
    status: Literal["ok", "degraded"]
    version: str
    env: str
    checks: dict[str, DependencyCheck]


class LiveResponse(BaseModel):
    status: Literal["ok"]


async def _check(fn: Callable[[], Awaitable[None]], limit_s: float) -> DependencyCheck:
    started = time.perf_counter()
    try:
        async with asyncio.timeout(limit_s):
            await fn()
    except Exception as exc:  # noqa: BLE001 - any failure means "not ok"; report its type only
        return DependencyCheck(ok=False, error=type(exc).__name__)
    return DependencyCheck(ok=True, latency_ms=round((time.perf_counter() - started) * 1000, 2))


@router.get("/health/live", response_model=LiveResponse)
async def live() -> LiveResponse:
    return LiveResponse(status="ok")


@router.get(
    "/health",
    response_model=HealthResponse,
    responses={503: {"model": HealthResponse, "description": "A dependency is unavailable"}},
)
async def health(request: Request, response: Response) -> HealthResponse:
    settings = request.app.state.settings
    timeout = settings.health_check_timeout_seconds
    pg, rd = await asyncio.gather(
        _check(lambda: db.ping(request.app.state.engine), timeout),
        _check(lambda: redis.ping(request.app.state.redis), timeout),
    )
    ok = pg.ok and rd.ok
    if not ok:
        response.status_code = 503
    return HealthResponse(
        status="ok" if ok else "degraded",
        version=settings.app_version,
        env=settings.app_env,
        checks={"postgres": pg, "redis": rd},
    )
