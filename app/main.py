"""FastAPI application factory. Run with: uvicorn app.main:app"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from app.audit.router import router as audit_router
from app.auth.router import router as auth_router
from app.core.config import Settings, get_settings
from app.core.db import create_engine
from app.core.errors import install_error_handlers
from app.core.logging import configure_logging
from app.core.redis import create_redis
from app.core.request_id import RequestIdMiddleware
from app.eta.router import router as eta_router
from app.eval.router import router as eval_router
from app.health.router import router as health_router
from app.orders.router import router as orders_router
from app.payments.router import router as payments_router
from app.riders.router import router as riders_router
from app.support.llm import CallBudget, GeminiPlanner
from app.support.router import router as support_router
from app.tracking.hub import TrackingHub, asyncpg_dsn
from app.tracking.router import router as tracking_router

DESCRIPTION = """
**Correct by construction. Intelligent by design. Load-tested locally, with correctness verified under
sustained workloads.**

Order dispatch and live tracking backend. Every error uses one format:
`{"error": {"code", "message", "details", "request_id"}}`.
"""


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.engine = create_engine(settings)
        app.state.redis = create_redis(settings)
        app.state.tracking = TrackingHub(
            asyncpg_dsn(settings.database_url),
            app.state.engine,
            listen=settings.tracking_listen_enabled,
            poll_seconds=settings.tracking_poll_seconds,
            max_streams=settings.tracking_max_streams,
        )
        await app.state.tracking.start()
        # Gemini for support answers only when a key is configured (ADR-0013); otherwise 4a answers.
        llm_http: httpx.AsyncClient | None = None
        app.state.support_llm = None
        if settings.gemini_api_key is not None and settings.gemini_api_key.get_secret_value():
            llm_http = httpx.AsyncClient()
            budget = CallBudget(
                settings.support_llm_calls_per_minute,
                settings.support_llm_calls_per_day,
                settings.support_llm_quota_cooldown_seconds,
            )
            app.state.support_llm = GeminiPlanner(llm_http, settings, budget)
        try:
            yield
        finally:
            if llm_http is not None:
                await llm_http.aclose()
            await app.state.tracking.stop()
            await app.state.redis.aclose()
            await app.state.engine.dispose()

    app = FastAPI(
        title=settings.app_name,
        version=settings.app_version,
        description=DESCRIPTION,
        docs_url="/docs",
        openapi_url="/openapi.json",
        redoc_url=None,
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.add_middleware(RequestIdMiddleware)
    install_error_handlers(app)
    app.include_router(health_router)
    app.include_router(auth_router)
    app.include_router(eval_router)
    app.include_router(orders_router)
    app.include_router(payments_router)
    app.include_router(riders_router)
    app.include_router(audit_router)
    app.include_router(tracking_router)
    app.include_router(support_router)
    app.include_router(eta_router)
    return app


app = create_app()
