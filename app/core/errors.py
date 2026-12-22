"""One error format for every non-2xx response, and the error taxonomy (DECISIONS.md ADR-0008).

    {"error": {"code": "UPPER_SNAKE", "message": "...", "details": {...}, "request_id": "..."}}

ApiError            expected, client-caused or business-rule rejection (4xx)
InvariantViolation  unexpected: a guarded write did not affect exactly one row -> 500, must never happen
"""

from typing import Any

import structlog
from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

log = structlog.get_logger(__name__)

_HTTP_CODE_NAMES = {
    400: "BAD_REQUEST",
    401: "UNAUTHENTICATED",
    403: "FORBIDDEN",
    404: "NOT_FOUND",
    405: "METHOD_NOT_ALLOWED",
    409: "CONFLICT",
    413: "PAYLOAD_TOO_LARGE",
    415: "UNSUPPORTED_MEDIA_TYPE",
    422: "VALIDATION_ERROR",
    429: "RATE_LIMITED",
}


class ApiError(Exception):
    """An expected rejection. Raise it anywhere in a request; the handler formats it."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details or {}
        self.headers = headers


class InvariantViolation(Exception):
    """A state the design says is impossible. Always a bug; the transaction must roll back."""

    def __init__(self, message: str, context: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.context = context or {}


def _request_id(request: Request) -> str | None:
    return getattr(request.state, "request_id", None)


def error_response(
    request: Request,
    status_code: int,
    code: str,
    message: str,
    details: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    body = {
        "error": {
            "code": code,
            "message": message,
            "details": details or {},
            "request_id": _request_id(request),
        }
    }
    merged = dict(headers or {})
    rid = _request_id(request)
    if rid:
        # Also set here: 500s are rendered outside the request-id middleware by Starlette.
        merged.setdefault("X-Request-ID", rid)
    return JSONResponse(status_code=status_code, content=jsonable_encoder(body), headers=merged)


async def _api_error_handler(request: Request, exc: ApiError) -> JSONResponse:
    log.info("business_rejection", code=exc.code, status=exc.status_code, path=request.url.path)
    return error_response(request, exc.status_code, exc.code, exc.message, exc.details, exc.headers)


async def _http_exception_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
    code = _HTTP_CODE_NAMES.get(exc.status_code, "HTTP_ERROR")
    message = exc.detail if isinstance(exc.detail, str) else code.replace("_", " ").capitalize()
    return error_response(request, exc.status_code, code, message, headers=getattr(exc, "headers", None))


async def _validation_error_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    fields = [
        {"loc": list(err.get("loc", ())), "msg": err.get("msg", ""), "type": err.get("type", "")}
        for err in exc.errors()
    ]
    return error_response(request, 422, "VALIDATION_ERROR", "Request validation failed", {"fields": fields})


async def _invariant_handler(request: Request, exc: InvariantViolation) -> JSONResponse:
    log.error("invariant_violation", message=str(exc), path=request.url.path, **exc.context)
    return error_response(request, 500, "INTERNAL_INVARIANT", "Internal consistency check failed")


async def _unhandled_handler(request: Request, exc: Exception) -> JSONResponse:
    log.exception("unhandled_exception", path=request.url.path)
    return error_response(request, 500, "INTERNAL_ERROR", "Internal server error")


def install_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(ApiError, _api_error_handler)  # type: ignore[arg-type]
    app.add_exception_handler(StarletteHTTPException, _http_exception_handler)  # type: ignore[arg-type]
    app.add_exception_handler(RequestValidationError, _validation_error_handler)  # type: ignore[arg-type]
    app.add_exception_handler(InvariantViolation, _invariant_handler)  # type: ignore[arg-type]
    app.add_exception_handler(Exception, _unhandled_handler)
