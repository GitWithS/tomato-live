"""GET /api/orders/{order_id}/eta (an extra endpoint; the frozen contract is unchanged, ADR-0014)."""

from uuid import UUID

from fastapi import APIRouter, Depends, Request

from app.auth.deps import current_principal
from app.auth.tokens import Principal
from app.core.errors import ApiError
from app.eta.schemas import EtaOut
from app.eta.service import order_eta

router = APIRouter(prefix="/api/orders", tags=["eta"])


@router.get(
    "/{order_id}/eta",
    response_model=EtaOut,
    responses={404: {"description": "No such order, or the caller is not a party to it"}},
)
async def get_eta(
    order_id: UUID, request: Request, principal: Principal = Depends(current_principal)
) -> EtaOut:
    """Estimated arrival from recorded positions, distances (haversine x road factor) and an assumed speed.

    `kind` says what the number means: `estimate` (from the assigned rider's latest recorded position),
    `earliest` (an optimistic lower bound: some leg is not known yet) or `none` (see `reason`). There is
    no traffic data, and no estimate is a guaranteed delivery time. Recomputed on every request, so it
    reflects the latest rider ping. Same access rule as GET /api/orders/{id}.
    """
    found = await order_eta(request.app.state.engine, order_id, principal, request.app.state.settings)
    if found is None:
        raise ApiError(404, "ORDER_NOT_FOUND", "Order not found")
    return found[1]
