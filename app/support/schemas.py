"""Request and response bodies for POST /api/support/ask (ADR-0006, ADR-0012)."""

import unicodedata
import uuid
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

MAX_QUESTION_CHARS = 500


class AskRequest(BaseModel):
    order_id: uuid.UUID = Field(
        description="The order the question is about. Every tool reads only this order."
    )
    question: str = Field(min_length=1, max_length=MAX_QUESTION_CHARS)

    @field_validator("question")
    @classmethod
    def clean_question(cls, value: str) -> str:
        # Control characters (including newlines) become spaces; the question is never echoed or stored.
        cleaned = "".join(" " if unicodedata.category(ch).startswith("C") else ch for ch in value)
        cleaned = " ".join(cleaned.split())
        if not cleaned:
            raise ValueError("question must contain visible text")
        return cleaned


class EvidenceOut(BaseModel):
    id: str = Field(description="Stable evidence id, e.g. order.status")
    value: Any = Field(description="The fact as read from the database (or derived, see derived_from)")
    display: str | None = Field(description="Exactly how the value appears in the answer, if it does")
    source: str = Field(description="Where the fact comes from: a column, or the derivation")
    derived_from: list[str] = Field(
        default_factory=list, description="Evidence ids a derived value is computed from"
    )


class AskResponse(BaseModel):
    order_id: uuid.UUID
    intent: str
    template_id: str = Field(description="The first (main) template of the answer")
    template_ids: list[str] = Field(description="Every template the answer is made of, in order")
    answer: str = Field(description="Written by the server from the evidence only")
    evidence: list[EvidenceOut] = Field(description="Exactly the evidence the answer uses")
    tools_called: list[str]
    unavailable: list[Literal["eta", "delay_cause"]] = Field(
        description="What the question asked for that this server cannot answer yet (never guessed)"
    )
    source: Literal["deterministic", "llm"]
    fallback_reason: str | None = Field(description="Why the answer is deterministic, when it is")
