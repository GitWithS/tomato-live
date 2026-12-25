"""Planners choose WHAT to say: an intent and an ordered list of template ids (ADR-0006, ADR-0012).

A planner never writes text. The service renders the chosen templates and re-checks every precondition, so
a planner (the deterministic one now, a Gemini-backed one in Milestone 4b) cannot make an answer state
something the facts contradict. If a plan cannot be rendered, the service falls back to this deterministic
plan.
"""

from dataclasses import dataclass
from typing import Protocol

from app.support import intents as I
from app.support.templates import TERMINAL, Facts, state_template, value


@dataclass(frozen=True)
class Plan:
    intent: str
    template_ids: tuple[str, ...]


class Planner(Protocol):
    async def plan(self, question: str, facts: Facts) -> Plan: ...


def _rider_answer(facts: Facts, state: str) -> list[str]:
    status = value(facts, "order.status")
    if value(facts, "dispatch.state") == "ASSIGNED" and "dispatch.rider_id" in facts:
        return ["RIDER_ASSIGNED"] + ([] if state == "ASSIGNED_AWAITING_PICKUP" else [state])
    if status in ("PLACED", "ACCEPTED"):
        return ["NO_RIDER_BEFORE_READY", state]
    if status == "READY":
        counts = "DISPATCH_COUNTS" if (value(facts, "dispatch.attempts") or 0) > 0 else "NO_RIDER_ASKED_YET"
        if value(facts, "dispatch.state") == "OFFERED":
            counts = "DISPATCH_COUNTS"
        return [state, counts]
    return [state]  # CANCELLED (or anything unexpected): just the truth about its state


def deterministic_plan(question: str, facts: Facts) -> Plan:
    c = I.classify(question)
    state = state_template(facts)
    status = value(facts, "order.status")
    terminal = status in TERMINAL
    if c.intent == I.OUT_OF_SCOPE:
        return Plan(c.intent, ("OUT_OF_SCOPE",))
    if c.intent == I.CANCELLATION:
        return Plan(c.intent, (state,) if status == "CANCELLED" else ("NOT_CANCELLED",))

    if c.intent in (I.RIDER_ASSIGNMENT, I.DISPATCH_PROGRESS):
        parts = _rider_answer(facts, state)
    elif c.intent == I.PAYMENT:
        parts = ["PAYMENT_CONFIRMED" if value(facts, "order.payment_status") == "PAID" else "PAYMENT_PENDING"]
    elif c.intent == I.DELAY_REASON:
        parts = ["DELAY_CAUSE_UNAVAILABLE", state] + (
            ["ORDER_AGE"] if status in ("PLACED", "ACCEPTED") else []
        )
    elif c.intent == I.DELIVERY_TIME:
        parts = ["ETA_UNAVAILABLE", state] if not terminal else [state]
    else:
        parts = [state]

    # If the question ALSO asks when / why-late, say plainly that this cannot be answered yet (never guessed).
    if c.asks_delay_cause and "DELAY_CAUSE_UNAVAILABLE" not in parts:
        parts.append("DELAY_CAUSE_UNAVAILABLE")
    if c.asks_eta and not terminal and "ETA_UNAVAILABLE" not in parts:
        parts.append("ETA_UNAVAILABLE")
    return Plan(c.intent, tuple(parts))


class DeterministicPlanner:
    async def plan(self, question: str, facts: Facts) -> Plan:
        return deterministic_plan(question, facts)
