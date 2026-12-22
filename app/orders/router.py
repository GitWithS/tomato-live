"""Order endpoints (frozen contract: CLAUDE.md section 1)."""

from uuid import UUID

from fastapi import APIRouter, Depends, Header, Request
from fastapi.responses import JSONResponse

from app.auth.deps import current_principal, require_roles
from app.auth.tokens import Principal
from app.core.errors import ApiError
from app.orders import service
from app.orders.schemas import CreateOrderRequest, OrderOut, StatusChangeRequest

router = APIRouter(prefix="/api/orders", tags=["orders"])


@router.post("", status_code=201, response_model=OrderOut)
async def create_order(
    body: CreateOrderRequest,
    request: Request,
    principal: Principal = Depends(require_roles("customer")),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> JSONResponse:
    """Create an order. Retrying with the same Idempotency-Key and body returns the original order."""
    key = (idempotency_key or "").strip()
    if not key or len(key) > 255:
        raise ApiError(400, "IDEMPOTENCY_KEY_REQUIRED", "Send an Idempotency-Key header (1-255 characters)")
    status_code, payload, replayed = await service.create_order(
        request.app.state.engine, principal, key, body
    )
    headers = {"Idempotent-Replayed": "true"} if replayed else {}
    return JSONResponse(status_code=status_code, content=payload, headers=headers)


@router.get("/{order_id}", response_model=OrderOut)
async def get_order(
    order_id: UUID, request: Request, principal: Principal = Depends(current_principal)
) -> OrderOut:
    return await service.get_order(request.app.state.engine, principal, order_id)


@router.post("/{order_id}/status", response_model=OrderOut)
async def change_status(
    order_id: UUID,
    body: StatusChangeRequest,
    request: Request,
    principal: Principal = Depends(current_principal),
) -> OrderOut:
    """Move an order to its next status. Illegal transitions return 409 with the allowed next statuses."""
    return await service.change_status(
        request.app.state.engine, principal, order_id, body.status, body.reason
    )
