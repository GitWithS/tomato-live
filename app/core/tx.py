"""Transaction helpers shared by every module."""

from typing import Any

from sqlalchemy.engine import CursorResult

from app.core.errors import InvariantViolation


def must_affect_one(result: CursorResult[Any], what: str, **context: object) -> None:
    """A guarded write ran under locks after validation; anything but exactly one row is a bug (ADR-0008)."""
    if result.rowcount != 1:
        raise InvariantViolation(f"{what} affected {result.rowcount} rows", {"what": what, **context})
