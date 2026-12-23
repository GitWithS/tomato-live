"""Admin audit endpoint: GET /api/admin/audit (extra endpoint; admins only)."""

from typing import Any

from fastapi import APIRouter, Depends, Request

from app.audit.checks import run_audit
from app.auth.deps import require_roles
from app.auth.tokens import Principal

router = APIRouter(prefix="/api/admin", tags=["admin"])


@router.get("/audit")
async def audit(request: Request, principal: Principal = Depends(require_roles("admin"))) -> dict[str, Any]:
    """Checks every dispatch rule on one consistent snapshot. `ok: true` means every count is 0."""
    return await run_audit(request.app.state.engine)
