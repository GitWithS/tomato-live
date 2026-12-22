"""Webhook signature verification (frozen contract: CLAUDE.md section 1).

    X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>

Rules:
- The HMAC is computed over the RAW request bytes. Re-serialising parsed JSON would change spacing or key
  order and break valid signatures.
- Comparison is constant-time (hmac.compare_digest), so response timing reveals nothing about the secret.
- Several v1 values are allowed (secret rotation); any one matching is enough.
- The timestamp is covered by the signature, so an attacker cannot refresh an old event's timestamp.
"""

import hashlib
import hmac
from dataclasses import dataclass

from app.core.errors import ApiError


@dataclass(frozen=True)
class SignatureHeader:
    timestamp: int
    signatures: tuple[str, ...]


def parse_header(value: str | None) -> SignatureHeader:
    if not value:
        raise ApiError(400, "INVALID_SIGNATURE_HEADER", "Missing X-Signature header")
    timestamp: int | None = None
    signatures: list[str] = []
    for part in value.split(","):
        key, sep, val = part.strip().partition("=")
        if not sep:
            continue
        if key == "t" and val.isdigit():
            timestamp = int(val)
        elif key == "v1" and val:
            signatures.append(val.strip().lower())
    if timestamp is None or not signatures:
        raise ApiError(400, "INVALID_SIGNATURE_HEADER", "X-Signature must contain t=<unix> and v1=<hex>")
    return SignatureHeader(timestamp=timestamp, signatures=tuple(signatures))


def expected_signature(secret: str, timestamp: int, raw_body: bytes) -> str:
    message = f"{timestamp}.".encode() + raw_body
    return hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()


def verify(header: SignatureHeader, secret: str, raw_body: bytes, now: int, tolerance_seconds: int) -> None:
    """Raise ApiError unless the signature is valid AND fresh. Signature is checked first."""
    expected = expected_signature(secret, header.timestamp, raw_body)
    if not any(hmac.compare_digest(expected, sig) for sig in header.signatures):
        raise ApiError(401, "INVALID_SIGNATURE", "Webhook signature does not match")
    if abs(now - header.timestamp) > tolerance_seconds:
        raise ApiError(
            400,
            "TIMESTAMP_OUT_OF_TOLERANCE",
            "Webhook timestamp is too old or too far in the future",
            {"tolerance_seconds": tolerance_seconds},
        )
