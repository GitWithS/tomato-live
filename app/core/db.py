"""Async Postgres engine (SQLAlchemy Core on asyncpg). One engine per process."""

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.core.config import Settings


def create_engine(settings: Settings) -> AsyncEngine:
    return create_async_engine(
        settings.database_url,
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
        pool_pre_ping=True,
        pool_recycle=1800,
        connect_args={
            # Bound lock waits and runaway statements (ADR-0004 defence in depth).
            "server_settings": {"lock_timeout": "2000", "statement_timeout": "5000"},
            "timeout": 5,
        },
    )


async def ping(engine: AsyncEngine) -> None:
    async with engine.connect() as conn:
        await conn.execute(text("SELECT 1"))
