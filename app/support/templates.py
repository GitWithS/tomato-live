"""Answer templates (ADR-0006, ADR-0012): fixed sentences whose every fact comes from evidence.

A template has:
- `text`: fixed words with named {slots}. The fixed words contain NO digits (a test enforces it), so every
  number, time and duration in an answer is a slot, and every slot is filled from one evidence item's display.
- `slots`: slot name -> evidence id. Rendering fails if that evidence is missing (or hidden from this caller).
- `uses`: evidence the fixed words assert (e.g. "your payment is confirmed" uses order.payment_status).
- `when`: the precondition on the facts. Rendering fails if it does not hold, so a template can never state
  something the facts contradict - whoever chose it (the deterministic planner now, a model in 4b).
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from app.support.tools import Evidence

Facts = Mapping[str, Evidence]

TERMINAL = ("DELIVERED", "CANCELLED")


def value(facts: Facts, evidence_id: str) -> object:
    item = facts.get(evidence_id)
    return None if item is None else item.value


def status_is(*statuses: str) -> Callable[[Facts], bool]:
    return lambda f: value(f, "order.status") in statuses


class TemplateError(Exception):
    """The template cannot truthfully be rendered from these facts."""


@dataclass(frozen=True)
class Template:
    id: str
    text: str
    when: Callable[[Facts], bool]
    slots: Mapping[str, str] = field(default_factory=dict)
    uses: tuple[str, ...] = ("order.status",)


def _ready_unassigned(state: str) -> Callable[[Facts], bool]:
    return lambda f: value(f, "order.status") == "READY" and value(f, "dispatch.state") == state


TEMPLATES: dict[str, Template] = {
    t.id: t
    for t in (
        # ---- one per order state (first matching one is "the state sentence") ----
        Template(
            "PLACED_AWAITING_PAYMENT",
            "Your order has been placed and its payment has not been confirmed yet.",
            lambda f: value(f, "order.status") == "PLACED" and value(f, "order.payment_status") == "PENDING",
            uses=("order.status", "order.payment_status"),
        ),
        Template(
            "PLACED_AWAITING_RESTAURANT",
            "Your payment is confirmed and the order is waiting for the restaurant to accept it.",
            lambda f: value(f, "order.status") == "PLACED" and value(f, "order.payment_status") == "PAID",
            uses=("order.status", "order.payment_status"),
        ),
        Template(
            "ACCEPTED_PREPARING",
            "The restaurant accepted your order at {accepted_at} and is preparing it.",
            status_is("ACCEPTED"),
            {"accepted_at": "order.accepted_at"},
        ),
        Template(
            "READY_SEARCHING",
            "Your order has been ready at the restaurant for {searching} and we are looking for a rider.",
            _ready_unassigned("SEARCHING"),
            {"searching": "dispatch.searching_minutes"},
            uses=("order.status", "dispatch.state"),
        ),
        Template(
            "READY_OFFERED",
            "Your order is ready and has been offered to a rider, who can accept it until {expires}.",
            _ready_unassigned("OFFERED"),
            {"expires": "dispatch.offer_expires_at"},
            uses=("order.status", "dispatch.state"),
        ),
        Template(
            "ASSIGNED_AWAITING_PICKUP",
            "A rider accepted your order at {assigned_at}; it is waiting at the restaurant to be picked up.",
            # dispatch.rider_id is asserted (uses), so it must be present - as in RIDER_ASSIGNED.
            lambda f: (
                value(f, "order.status") == "READY"
                and value(f, "dispatch.state") == "ASSIGNED"
                and "dispatch.rider_id" in f
            ),
            {"assigned_at": "dispatch.assigned_at"},
            uses=("order.status", "dispatch.state", "dispatch.rider_id"),
        ),
        Template(
            "PICKED_UP",
            "The rider picked up your order at {picked_up_at} and it is out for delivery.",
            status_is("PICKED_UP"),
            {"picked_up_at": "order.picked_up_at"},
        ),
        Template(
            "DELIVERED",
            "Your order was delivered at {delivered_at}.",
            status_is("DELIVERED"),
            {"delivered_at": "order.delivered_at"},
        ),
        Template(
            "CANCELLED_WITH_REASON",  # renders only where order.cancel_reason is visible (admins)
            "This order was cancelled at {cancelled_at}. Recorded reason: {reason}.",
            lambda f: value(f, "order.status") == "CANCELLED" and "order.cancel_reason" in f,
            {"cancelled_at": "order.cancelled_at", "reason": "order.cancel_reason"},
        ),
        Template(
            "CANCELLED",
            "This order was cancelled at {cancelled_at}.",
            status_is("CANCELLED"),
            {"cancelled_at": "order.cancelled_at"},
        ),
        Template(  # last resort if a state sentence cannot be rendered: always true, always renderable
            "STATUS_GENERIC",
            "Your order is currently {status}.",
            lambda f: "order.status" in f,
            {"status": "order.status"},
        ),
        # ---- rider and dispatch ----
        Template(
            "RIDER_ASSIGNED",
            "A rider accepted this order at {assigned_at}.",
            lambda f: value(f, "dispatch.state") == "ASSIGNED" and "dispatch.rider_id" in f,
            {"assigned_at": "dispatch.assigned_at"},
            uses=("dispatch.state", "dispatch.rider_id"),
        ),
        Template(
            "NO_RIDER_BEFORE_READY",
            "No rider is assigned yet: a rider is requested once the restaurant marks the order ready.",
            lambda f: value(f, "order.status") in ("PLACED", "ACCEPTED") and "dispatch.rider_id" not in f,
            uses=("order.status", "dispatch.state"),
        ),
        Template(
            "NO_RIDER_ASKED_YET",
            "No rider has been asked yet.",
            lambda f: (
                value(f, "order.status") == "READY"
                and value(f, "dispatch.state") == "SEARCHING"
                and value(f, "dispatch.attempts") == 0
            ),
            uses=("order.status", "dispatch.state", "dispatch.attempts"),
        ),
        Template(
            "DISPATCH_COUNTS",
            "Riders asked so far: {attempts}; declined: {declined}; timed out: {timed_out}.",
            lambda f: (
                value(f, "order.status") == "READY"
                and value(f, "dispatch.state") in ("SEARCHING", "OFFERED")
                and (value(f, "dispatch.attempts") or 0) > 0
            ),
            {
                "attempts": "dispatch.attempts",
                "declined": "dispatch.declined",
                "timed_out": "dispatch.timed_out",
            },
            uses=("order.status", "dispatch.state"),
        ),
        # ---- payment and cancellation ----
        Template(
            "PAYMENT_CONFIRMED",
            "Your payment for this order is confirmed.",
            lambda f: value(f, "order.payment_status") == "PAID",
            uses=("order.payment_status",),
        ),
        Template(
            "PAYMENT_PENDING",
            "Payment for this order has not been confirmed yet.",
            lambda f: value(f, "order.payment_status") == "PENDING",
            uses=("order.payment_status",),
        ),
        Template(
            "NOT_CANCELLED",
            "This order is not cancelled; it is currently {status}.",
            lambda f: "order.status" in f and value(f, "order.status") != "CANCELLED",
            {"status": "order.status"},
        ),
        # ---- explicitly unavailable: never guessed ----
        Template(
            "ETA_UNAVAILABLE",
            "I can't estimate a delivery time for this order yet.",
            lambda f: "order.status" in f and value(f, "order.status") not in TERMINAL,
        ),
        Template(
            "DELAY_CAUSE_UNAVAILABLE",
            "I don't have enough recorded information to say what caused a delay.",
            lambda f: "order.status" in f,
        ),
        Template(
            "ORDER_AGE",
            "The order was placed {age} ago.",
            lambda f: value(f, "order.status") in ("PLACED", "ACCEPTED"),
            {"age": "order.age_minutes"},
        ),
        Template(
            "OUT_OF_SCOPE",
            "I can only answer questions about this order's status, rider, payment and delivery progress.",
            lambda f: True,
            uses=(),
        ),
    )
}

# The state sentence: the first of these whose precondition holds.
STATE_TEMPLATES = (
    "PLACED_AWAITING_PAYMENT",
    "PLACED_AWAITING_RESTAURANT",
    "ACCEPTED_PREPARING",
    "READY_SEARCHING",
    "READY_OFFERED",
    "ASSIGNED_AWAITING_PICKUP",
    "PICKED_UP",
    "DELIVERED",
    "CANCELLED_WITH_REASON",
    "CANCELLED",
)


def state_template(facts: Facts) -> str:
    for template_id in STATE_TEMPLATES:
        if TEMPLATES[template_id].when(facts):
            return template_id
    return "STATUS_GENERIC"


def render(template_id: str, facts: Facts) -> tuple[str, list[str]]:
    """The sentence and the evidence ids it rests on. Raises TemplateError rather than say anything untrue."""
    template = TEMPLATES.get(template_id)
    if template is None:
        raise TemplateError(f"unknown template {template_id}")
    if not template.when(facts):
        raise TemplateError(f"{template_id}: precondition does not hold for these facts")
    filled: dict[str, str] = {}
    used: list[str] = [e for e in template.uses if e in facts]
    for slot, evidence_id in template.slots.items():
        item = facts.get(evidence_id)
        if item is None or item.display is None:
            raise TemplateError(f"{template_id}: no displayable evidence {evidence_id} for slot {slot}")
        filled[slot] = item.display
        used.append(evidence_id)
    return template.text.format(**filled), used


def with_sources(evidence_ids: list[str], facts: Facts) -> list[str]:
    """Add what derived evidence is derived from (e.g. searching_minutes -> ready_at, db.now), in order."""
    out: list[str] = []
    pending = list(evidence_ids)
    while pending:
        evidence_id = pending.pop(0)
        if evidence_id in out or evidence_id not in facts:
            continue
        out.append(evidence_id)
        pending.extend(facts[evidence_id].derived_from)
    return out
