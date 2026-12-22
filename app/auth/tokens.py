"""JWT issue and verification.

- HS256 only, pinned on decode (a token claiming "alg": "none" or RS256 is rejected).
- Required claims: sub (user id), role, iss, iat, exp.
- Stateless: tokens are not looked up in the database (trade-off: no per-token revocation).
"""

import time
import uuid
from dataclasses import dataclass

import jwt

ROLES = ("customer", "restaurant", "rider", "admin")
ALGORITHM = "HS256"


@dataclass(frozen=True)
class Principal:
    """Who is calling: the authenticated user's id and role."""

    id: uuid.UUID
    role: str


class InvalidTokenError(Exception):
    """Raised for any token that is missing claims, expired, tampered with or otherwise unusable."""


def issue_token(
    subject: uuid.UUID,
    role: str,
    *,
    secret: str,
    issuer: str,
    ttl_seconds: int,
    now: float | None = None,
) -> str:
    if role not in ROLES:
        raise ValueError(f"unknown role: {role}")
    issued_at = int(time.time() if now is None else now)
    claims = {
        "sub": str(subject),
        "role": role,
        "iss": issuer,
        "iat": issued_at,
        "exp": issued_at + ttl_seconds,
    }
    return jwt.encode(claims, secret, algorithm=ALGORITHM)


def verify_token(token: str, *, secret: str, issuer: str) -> Principal:
    try:
        claims = jwt.decode(
            token,
            secret,
            algorithms=[ALGORITHM],
            issuer=issuer,
            options={"require": ["sub", "role", "iss", "iat", "exp"]},
        )
    except jwt.PyJWTError as exc:
        raise InvalidTokenError(type(exc).__name__) from exc

    role = claims["role"]
    if role not in ROLES:
        raise InvalidTokenError("unknown role")
    try:
        subject = uuid.UUID(str(claims["sub"]))
    except ValueError as exc:
        raise InvalidTokenError("subject is not a UUID") from exc
    return Principal(id=subject, role=role)
