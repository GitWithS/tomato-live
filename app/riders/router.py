"""Rider endpoints (frozen contract: CLAUDE.md section 1). Offers and accept arrive in Milestone D."""

from uuid import UUID

from fastapi import APIRouter, Depends, Request

from app.auth.deps import require_roles
from app.auth.tokens import Principal
from app.core.errors import ApiError
from app.riders import presence
from app.riders.schemas import LocationIn, LocationOut

router = APIRouter(prefix="/api/riders", tags=["riders"])


@router.post("/{rider_id}/location", response_model=LocationOut)
async def update_location(
    rider_id: UUID,
    body: LocationIn,
    request: Request,
    principal: Principal = Depends(require_roles("rider")),
) -> LocationOut:
    """Location ping (expected every 5 s). Marks the rider ONLINE; 60 s without a ping makes them OFFLINE."""
    if principal.id != rider_id:
        raise ApiError(403, "FORBIDDEN", "Riders can only report their own location")
    result = await presence.record_ping(
        request.app.state.engine, request.app.state.redis, rider_id, body.lat, body.lng
    )
    return LocationOut(rider_id=result.rider_id, status=result.status, last_seen_at=result.last_seen_at)
