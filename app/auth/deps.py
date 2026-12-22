"""FastAPI dependencies for authentication (who are you?) and authorisation (may you do this?)."""

from collections.abc import Awaitable, Callable

from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.auth.tokens import InvalidTokenError, Principal, verify_token
from app.core.errors import ApiError

_bearer = HTTPBearer(auto_error=False)  # also adds the "Authorize" button to /docs
_CHALLENGE = {"WWW-Authenticate": "Bearer"}


async def current_principal(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
) -> Principal:
    if credentials is None:
        raise ApiError(401, "UNAUTHENTICATED", "Missing bearer token", headers=_CHALLENGE)
    settings = request.app.state.settings
    try:
        return verify_token(credentials.credentials, secret=settings.jwt_secret, issuer=settings.jwt_issuer)
    except InvalidTokenError as exc:
        raise ApiError(401, "INVALID_TOKEN", "Token is invalid or expired", headers=_CHALLENGE) from exc


def require_roles(*roles: str) -> Callable[..., Awaitable[Principal]]:
    """Dependency factory: `Depends(require_roles("restaurant", "admin"))`."""

    async def _check(principal: Principal = Depends(current_principal)) -> Principal:
        if principal.role not in roles:
            raise ApiError(
                403, "FORBIDDEN", "This role may not perform this action", {"allowed": list(roles)}
            )
        return principal

    return _check
