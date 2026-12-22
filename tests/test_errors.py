"""One error format everywhere, request ids, taxonomy."""

from fastapi import APIRouter
from pydantic import BaseModel

from app.core.errors import ApiError, InvariantViolation
from app.main import create_app
from tests.conftest import client_for, make_settings


def _assert_error_shape(body: dict, code: str) -> None:
    assert set(body) == {"error"}
    err = body["error"]
    assert set(err) == {"code", "message", "details", "request_id"}
    assert err["code"] == code
    assert isinstance(err["message"], str) and err["message"]
    assert isinstance(err["details"], dict)
    assert err["request_id"]


def _app_with_probe_routes():
    app = create_app(make_settings())
    router = APIRouter(prefix="/_probe")

    class Body(BaseModel):
        qty: int

    @router.post("/validate")
    async def validate(body: Body) -> dict:
        return {"qty": body.qty}

    @router.get("/conflict")
    async def conflict() -> dict:
        raise ApiError(409, "ILLEGAL_TRANSITION", "Cannot go from PLACED to DELIVERED", {"allowed": ["X"]})

    @router.get("/invariant")
    async def invariant() -> dict:
        raise InvariantViolation("guarded write affected 0 rows", {"table": "riders"})

    @router.get("/boom")
    async def boom() -> dict:
        raise RuntimeError("secret internal detail")

    app.include_router(router)
    return app


async def test_404_uses_standard_format(client):
    r = await client.get("/nope")
    assert r.status_code == 404
    _assert_error_shape(r.json(), "NOT_FOUND")


async def test_405_uses_standard_format(client):
    r = await client.post("/health")
    assert r.status_code == 405
    _assert_error_shape(r.json(), "METHOD_NOT_ALLOWED")


async def test_422_validation_lists_fields():
    async for c in client_for(_app_with_probe_routes()):
        r = await c.post("/_probe/validate", json={"qty": "many"})
        assert r.status_code == 422
        body = r.json()
        _assert_error_shape(body, "VALIDATION_ERROR")
        assert body["error"]["details"]["fields"][0]["loc"] == ["body", "qty"]


async def test_malformed_json_is_422_not_500():
    async for c in client_for(_app_with_probe_routes()):
        r = await c.post(
            "/_probe/validate", content=b"{not json", headers={"content-type": "application/json"}
        )
        assert r.status_code == 422
        _assert_error_shape(r.json(), "VALIDATION_ERROR")


async def test_business_conflict_keeps_code_and_details():
    async for c in client_for(_app_with_probe_routes()):
        r = await c.get("/_probe/conflict")
        assert r.status_code == 409
        body = r.json()
        _assert_error_shape(body, "ILLEGAL_TRANSITION")
        assert body["error"]["details"] == {"allowed": ["X"]}


async def test_invariant_violation_is_500_internal_invariant():
    async for c in client_for(_app_with_probe_routes()):
        r = await c.get("/_probe/invariant")
        assert r.status_code == 500
        _assert_error_shape(r.json(), "INTERNAL_INVARIANT")
        assert "riders" not in r.text  # context is logged, never returned


async def test_unhandled_exception_hides_internals():
    async for c in client_for(_app_with_probe_routes()):
        r = await c.get("/_probe/boom")
        assert r.status_code == 500
        _assert_error_shape(r.json(), "INTERNAL_ERROR")
        assert "secret internal detail" not in r.text
        assert r.headers["x-request-id"] == r.json()["error"]["request_id"]


async def test_request_id_echoed_and_generated(client):
    r = await client.get("/nope", headers={"X-Request-ID": "abc-123"})
    assert r.headers["x-request-id"] == "abc-123"
    assert r.json()["error"]["request_id"] == "abc-123"
    assert r.headers.get_list("x-request-id") == ["abc-123"]  # no duplicate header

    r = await client.get("/health/live")
    assert len(r.headers["x-request-id"]) == 32


async def test_unsafe_request_id_is_replaced(client):
    r = await client.get("/health/live", headers={"X-Request-ID": "bad id\nwith newline"})
    assert r.headers["x-request-id"] != "bad id\nwith newline"
