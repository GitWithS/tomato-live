"""Health and docs."""

from app.main import create_app
from tests.conftest import client_for, make_settings


async def test_health_ok_with_real_dependencies(client):
    r = await client.get("/health")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["status"] == "ok"
    assert body["checks"]["postgres"]["ok"] is True
    assert body["checks"]["redis"]["ok"] is True


async def test_health_degraded_when_redis_unreachable():
    app = create_app(make_settings(redis_url="redis://127.0.0.1:1/0"))
    async for c in client_for(app):
        r = await c.get("/health")
        assert r.status_code == 503
        body = r.json()
        assert body["status"] == "degraded"
        assert body["checks"]["redis"]["ok"] is False
        assert body["checks"]["postgres"]["ok"] is True


async def test_health_degraded_when_postgres_unreachable():
    app = create_app(make_settings(database_url="postgresql+asyncpg://x:y@127.0.0.1:1/none"))
    async for c in client_for(app):
        r = await c.get("/health")
        assert r.status_code == 503
        assert r.json()["checks"]["postgres"]["ok"] is False


async def test_liveness_does_not_touch_dependencies():
    app = create_app(
        make_settings(
            redis_url="redis://127.0.0.1:1/0", database_url="postgresql+asyncpg://x:y@127.0.0.1:1/none"
        )
    )
    async for c in client_for(app):
        r = await c.get("/health/live")
        assert r.status_code == 200
        assert r.json() == {"status": "ok"}


async def test_docs_and_openapi_served(client):
    r = await client.get("/docs")
    assert r.status_code == 200
    assert "swagger" in r.text.lower()
    spec = (await client.get("/openapi.json")).json()
    assert spec["info"]["title"] == "Tomato Live — Intelligent Delivery Orchestration Engine"
    assert "/health" in spec["paths"]
