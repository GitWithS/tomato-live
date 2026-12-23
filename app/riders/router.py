"""Rider endpoints (frozen contract: CLAUDE.md section 1; reject is an extra endpoint, ADR-0010)."""

from uuid import UUID

from fastapi import APIRouter, Depends, Request

from app.auth.deps import require_roles
from app.auth.tokens import Principal
from app.core.errors import ApiError
from app.dispatch import offers as offer_actions
from app.riders import presence
from app.riders.schemas import LocationIn, LocationOut, OfferDecisionOut, OffersOut, RejectIn

router = APIRouter(prefix="/api/riders", tags=["riders"])


def _own(principal: Principal, rider_id: UUID, *, admin_may_read: bool = False) -> None:
    if principal.id == rider_id or (admin_may_read and principal.role == "admin"):
        return
    raise ApiError(403, "FORBIDDEN", "Riders can only act on their own account")


@router.post("/{rider_id}/location", response_model=LocationOut)
async def update_location(
    rider_id: UUID,
    body: LocationIn,
    request: Request,
    principal: Principal = Depends(require_roles("rider")),
) -> LocationOut:
    """Location ping (expected every 5 s). Marks the rider ONLINE; 60 s without a ping makes them OFFLINE."""
    _own(principal, rider_id)
    result = await presence.record_ping(
        request.app.state.engine, request.app.state.redis, rider_id, body.lat, body.lng
    )
    return LocationOut(rider_id=result.rider_id, status=result.status, last_seen_at=result.last_seen_at)


@router.get("/{rider_id}/offers", response_model=OffersOut)
async def list_offers(
    rider_id: UUID,
    request: Request,
    principal: Principal = Depends(require_roles("rider", "admin")),
) -> OffersOut:
    """The rider's open offers (PENDING and not yet expired), oldest first."""
    _own(principal, rider_id, admin_may_read=True)
    return OffersOut(offers=await offer_actions.list_offers(request.app.state.engine, rider_id))


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=OfferDecisionOut)
async def accept_offer(
    rider_id: UUID,
    offer_id: UUID,
    request: Request,
    principal: Principal = Depends(require_roles("rider")),
) -> OfferDecisionOut:
    """200 = you are assigned. 409 OFFER_EXPIRED = too late (t >= expires_at). 409 OFFER_NOT_PENDING."""
    _own(principal, rider_id)
    result = await offer_actions.accept_offer(request.app.state.engine, rider_id, offer_id)
    return OfferDecisionOut(**result)


@router.post("/{rider_id}/offers/{offer_id}/reject", response_model=OfferDecisionOut)
async def reject_offer(
    rider_id: UUID,
    offer_id: UUID,
    request: Request,
    body: RejectIn | None = None,
    principal: Principal = Depends(require_roles("rider")),
) -> OfferDecisionOut:
    """Decline an offer: the slot is freed and the order goes to the next rider (extra endpoint, ADR-0010)."""
    _own(principal, rider_id)
    result = await offer_actions.reject_offer(
        request.app.state.engine, rider_id, offer_id, body.reason if body else None
    )
    return OfferDecisionOut(**result)
