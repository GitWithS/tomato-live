"""POST /api/payments/webhook (frozen contract, CLAUDE.md section 1). The HMAC signature is the auth."""

import time

from fastapi import APIRouter, Header, Request
from fastapi.responses import JSONResponse

from app.core.errors import ApiError
from app.payments import service
from app.payments.signature import parse_header, verify

router = APIRouter(prefix="/api/payments", tags=["payments"])

MAX_BODY_BYTES = 64 * 1024

_REQUEST_DOC = {
    "requestBody": {
        "required": True,
        "content": {
            "application/json": {
                "schema": {
                    "type": "object",
                    "required": ["id", "type", "data"],
                    "properties": {
                        "id": {"type": "string"},
                        "type": {"type": "string", "example": "payment.succeeded"},
                        "data": {
                            "type": "object",
                            "properties": {
                                "order_id": {"type": "string", "format": "uuid"},
                                "amount": {"type": "number", "example": 598.99},
                            },
                        },
                    },
                }
            }
        },
    }
}


@router.post("/webhook", openapi_extra=_REQUEST_DOC)
async def payment_webhook(
    request: Request, x_signature: str | None = Header(default=None, alias="X-Signature")
) -> JSONResponse:
    """Verify the signature over the raw body, reject stale or replayed events, then apply the payment."""
    raw = await request.body()  # raw bytes: the signature covers exactly these
    if len(raw) > MAX_BODY_BYTES:
        raise ApiError(413, "PAYLOAD_TOO_LARGE", "Webhook body is too large")

    settings = request.app.state.settings
    header = parse_header(x_signature)
    verify(header, settings.payment_webhook_secret, raw, int(time.time()), settings.webhook_tolerance_seconds)

    event = service.parse_event(raw)
    outcome = await service.process(
        request.app.state.engine, event, header.timestamp, settings.auto_accept_on_payment
    )
    if outcome.error is not None:
        raise outcome.error  # raised AFTER commit, so the event stays recorded (replays stay rejected)
    return JSONResponse(status_code=outcome.status_code, content=outcome.body)
