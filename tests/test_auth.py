"""JWT issue/verify and the auth dependencies."""

import time
import uuid

import jwt
import pytest
from fastapi import APIRouter, Depends

from app.auth.deps import require_roles
from app.auth.tokens import InvalidTokenError, Principal, issue_token, verify_token
from app.main import create_app
from tests.conftest import client_for, make_settings

SECRET = "s" * 48
ISSUER = "tomato-live"


def _token(role: str = "rider", **kw) -> tuple[uuid.UUID, str]:
    sub = uuid.uuid4()
    return sub, issue_token(sub, role, secret=SECRET, issuer=ISSUER, ttl_seconds=60, **kw)


def test_round_trip():
    sub, tok = _token("restaurant")
    assert verify_token(tok, secret=SECRET, issuer=ISSUER) == Principal(id=sub, role="restaurant")


def test_expired_token_rejected():
    _, tok = _token(now=time.time() - 3600)
    with pytest.raises(InvalidTokenError):
        verify_token(tok, secret=SECRET, issuer=ISSUER)


def test_wrong_secret_rejected():
    _, tok = _token()
    with pytest.raises(InvalidTokenError):
        verify_token(tok, secret="other" * 10, issuer=ISSUER)


def test_wrong_issuer_rejected():
    _, tok = _token()
    with pytest.raises(InvalidTokenError):
        verify_token(tok, secret=SECRET, issuer="someone-else")


def test_alg_none_rejected():
    now = int(time.time())
    claims = {"sub": str(uuid.uuid4()), "role": "admin", "iss": ISSUER, "iat": now, "exp": now + 60}
    forged = jwt.encode(claims, None, algorithm="none")
    with pytest.raises(InvalidTokenError):
        verify_token(forged, secret=SECRET, issuer=ISSUER)


def test_missing_role_rejected():
    now = int(time.time())
    claims = {"sub": str(uuid.uuid4()), "iss": ISSUER, "iat": now, "exp": now + 60}
    with pytest.raises(InvalidTokenError):
        verify_token(jwt.encode(claims, SECRET, algorithm="HS256"), secret=SECRET, issuer=ISSUER)


def test_unknown_role_cannot_be_issued_or_accepted():
    with pytest.raises(ValueError):
        issue_token(uuid.uuid4(), "superuser", secret=SECRET, issuer=ISSUER, ttl_seconds=60)
    now = int(time.time())
    claims = {"sub": str(uuid.uuid4()), "role": "superuser", "iss": ISSUER, "iat": now, "exp": now + 60}
    with pytest.raises(InvalidTokenError):
        verify_token(jwt.encode(claims, SECRET, algorithm="HS256"), secret=SECRET, issuer=ISSUER)


def _app_with_admin_route():
    settings = make_settings(jwt_secret=SECRET)
    app = create_app(settings)
    router = APIRouter()

    @router.get("/_probe/admin-only")
    async def admin_only(p: Principal = Depends(require_roles("admin"))) -> dict:
        return {"ok": True}

    app.include_router(router)
    return app


async def test_me_requires_token(client):
    r = await client.get("/api/auth/me")
    assert r.status_code == 401
    assert r.json()["error"]["code"] == "UNAUTHENTICATED"
    assert r.headers["www-authenticate"] == "Bearer"


async def test_me_rejects_garbage_token(client):
    r = await client.get("/api/auth/me", headers={"Authorization": "Bearer not-a-jwt"})
    assert r.status_code == 401
    assert r.json()["error"]["code"] == "INVALID_TOKEN"


async def test_me_returns_identity():
    sub, tok = _token("customer")
    async for c in client_for(_app_with_admin_route()):
        r = await c.get("/api/auth/me", headers={"Authorization": f"Bearer {tok}"})
        assert r.status_code == 200
        assert r.json() == {"id": str(sub), "role": "customer"}


async def test_role_guard_forbids_and_allows():
    _, rider_tok = _token("rider")
    _, admin_tok = _token("admin")
    async for c in client_for(_app_with_admin_route()):
        r = await c.get("/_probe/admin-only", headers={"Authorization": f"Bearer {rider_tok}"})
        assert r.status_code == 403
        assert r.json()["error"]["code"] == "FORBIDDEN"
        r = await c.get("/_probe/admin-only", headers={"Authorization": f"Bearer {admin_tok}"})
        assert r.status_code == 200
