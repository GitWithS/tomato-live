"""Who may see which evidence (ADR-0011 applied to support answers, ADR-0012).

Admins see every item. Everyone else sees only items marked public; the rest are DROPPED here, before any
planner or template sees the facts, so an answer for a non-admin cannot be built from private data at all.
"""

from collections.abc import Iterable

from app.support.tools import Evidence


def visible_evidence(items: Iterable[Evidence], role: str) -> dict[str, Evidence]:
    return {e.id: e for e in items if role == "admin" or e.public}
