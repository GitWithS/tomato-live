"""Auth endpoints."""

from uuid import UUID

from fastapi import APIRouter, Depends
from pydantic import BaseModel

from app.auth.deps import current_principal
from app.auth.tokens import Principal

router = APIRouter(prefix="/api/auth", tags=["auth"])


class MeResponse(BaseModel):
    id: UUID
    role: str


@router.get("/me", response_model=MeResponse)
async def me(principal: Principal = Depends(current_principal)) -> MeResponse:
    """Return the caller's identity as decoded from the bearer token."""
    return MeResponse(id=principal.id, role=principal.role)
