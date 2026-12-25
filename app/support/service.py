"""Answering one support question (ADR-0006, ADR-0012).

1. bound_order(): one read-only REPEATABLE READ transaction; the order-access check runs inside it.
2. Every tool runs on that BoundOrder (same snapshot, same order).
3. visible_evidence(): non-admins lose every admin-only item before anything is planned.
4. A planner chooses an intent and templates; 5. every template is rendered with its precondition checked.
   If the plan cannot be rendered, the deterministic plan is used; if even a state sentence cannot be
   rendered (unexpected data), STATUS_GENERIC is used. Nothing is ever guessed.
6. The response carries exactly the evidence the answer rests on, plus what was unavailable.

With a Gemini planner (Milestone 4b, ADR-0013) step 4 is the model's choice: every template must render
with its precondition AND rest only on evidence the model was given by tools it called; the server adds the
ETA / delay-cause "unavailable" sentences the question asks for. Any failure -> the deterministic answer
with the fallback reason. `tools_called` lists the data tools the model requested when source is "llm",
and the three tools the server ran otherwise.

Logged: intent, templates, source, fallback reason, tools and latency - never the question text.
"""

import time
import uuid
from typing import Any

import structlog
from sqlalchemy.ext.asyncio import AsyncEngine

from app.auth.tokens import Principal
from app.support.context import bound_order
from app.support.intents import classify
from app.support.llm import GeminiPlanner
from app.support.planner import DeterministicPlanner, Plan, Planner, deterministic_plan
from app.support.schemas import AskResponse, EvidenceOut
from app.support.templates import TERMINAL, TemplateError, render, value, with_sources
from app.support.tools import TOOLS, Evidence
from app.support.visibility import visible_evidence

log = structlog.get_logger(__name__)

UNAVAILABLE_BY_TEMPLATE = {"ETA_UNAVAILABLE": "eta", "DELAY_CAUSE_UNAVAILABLE": "delay_cause"}


def _render_plan(plan: Plan, facts: dict[str, Evidence]) -> tuple[str, list[str]]:
    sentences: list[str] = []
    used: list[str] = []
    for template_id in plan.template_ids:
        sentence, ids = render(template_id, facts)
        sentences.append(sentence)
        used.extend(ids)
    return " ".join(sentences), used


def _with_unavailable(plan: Plan, question: str, facts: dict[str, Evidence]) -> Plan:
    """Add what the question asks for but cannot be answered yet - never silently dropped (4a rule)."""
    c = classify(question)
    parts = list(plan.template_ids)
    if c.asks_delay_cause and "DELAY_CAUSE_UNAVAILABLE" not in parts:
        parts.append("DELAY_CAUSE_UNAVAILABLE")
    if c.asks_eta and value(facts, "order.status") not in TERMINAL and "ETA_UNAVAILABLE" not in parts:
        parts.append("ETA_UNAVAILABLE")
    return Plan(plan.intent, tuple(parts))


def _render_model_plan(
    chosen: Plan,
    question: str,
    facts: dict[str, Evidence],
    given: frozenset[str],
    declared: frozenset[str],
) -> tuple[Plan, str, list[str]]:
    """Render the model's choice. Every template IT chose must rest only on evidence it was given, and its
    declared evidence_ids must be EXACTLY the evidence those templates rest on: none missing, none extra."""
    required: set[str] = set()
    for template_id in chosen.template_ids:
        _, ids = render(template_id, facts)  # precondition re-checked here
        if not set(ids) <= given:
            raise TemplateError(f"{template_id}: rests on evidence the model was not given")
        required.update(ids)
    if declared != required:
        raise TemplateError("declared evidence_ids do not match the chosen templates")
    plan = _with_unavailable(chosen, question, facts)
    answer, used = _render_plan(plan, facts)
    return plan, answer, used


def _json_value(v: Any) -> Any:
    return v.isoformat() if hasattr(v, "isoformat") else v


async def answer_question(
    engine: AsyncEngine,
    order_id: uuid.UUID,
    question: str,
    principal: Principal,
    planner: Planner | None = None,
    llm: GeminiPlanner | None = None,
) -> AskResponse:
    started = time.monotonic()
    async with bound_order(engine, order_id, principal) as bound:
        by_tool = {name: await tool(bound) for name, tool in TOOLS.items()}
    # The connection is released here: nothing below (including Gemini) holds it.
    facts = visible_evidence([e for items in by_tool.values() for e in items], principal.role)

    source, fallback_reason, tools_called = "deterministic", "llm_disabled", list(TOOLS)
    model_answer: tuple[Plan, str, list[str]] | None = None
    if llm is not None and planner is None:
        tool_facts = {name: visible_evidence(items, principal.role) for name, items in by_tool.items()}
        try:  # nothing on the model path may break the deterministic answer
            outcome = await llm.plan(question, tool_facts)
            fallback_reason = outcome.reason or "invalid_model_output"
            if outcome.plan is not None:
                try:
                    model_answer = _render_model_plan(
                        outcome.plan, question, facts, outcome.given_ids, outcome.declared_evidence
                    )
                    source, fallback_reason, tools_called = "llm", None, outcome.tools_called
                except TemplateError as exc:  # our own fixed messages, never model or provider content
                    log.info("support_llm_choice_rejected", order_id=str(order_id), error=str(exc))
        except Exception as exc:  # not BaseException: task cancellation still propagates
            model_answer, fallback_reason = None, "internal_error"
            source, tools_called = "deterministic", list(TOOLS)
            log.warning("support_llm_failed", order_id=str(order_id), error_type=type(exc).__name__)

    if model_answer is not None:
        plan, answer, used = model_answer
    else:
        plan = await (planner or DeterministicPlanner()).plan(question, facts)
        try:
            answer, used = _render_plan(plan, facts)
        except TemplateError as exc:
            log.warning("support_plan_rejected", order_id=str(order_id), error=str(exc))
            plan = deterministic_plan(question, facts)
            try:
                answer, used = _render_plan(plan, facts)
            except TemplateError as inner:  # unexpected data: the one sentence that is always true
                log.warning("support_state_unrenderable", order_id=str(order_id), error=str(inner))
                plan = Plan(plan.intent, ("STATUS_GENERIC",))
                answer, used = _render_plan(plan, facts)

    ids = with_sources(used, facts)
    unavailable = [UNAVAILABLE_BY_TEMPLATE[t] for t in plan.template_ids if t in UNAVAILABLE_BY_TEMPLATE]
    response = AskResponse(
        order_id=order_id,
        intent=plan.intent,
        template_id=plan.template_ids[0],
        template_ids=list(plan.template_ids),
        answer=answer,
        evidence=[
            EvidenceOut(
                id=facts[i].id,
                value=_json_value(facts[i].value),
                display=facts[i].display,
                source=facts[i].source,
                derived_from=list(facts[i].derived_from),
            )
            for i in ids
        ],
        tools_called=tools_called,
        unavailable=unavailable,
        source=source,
        fallback_reason=fallback_reason,
    )
    log.info(
        "support_answered",
        order_id=str(order_id),
        role=principal.role,
        intent=response.intent,
        templates=response.template_ids,
        source=response.source,
        fallback_reason=response.fallback_reason,
        tools=response.tools_called,
        ms=round((time.monotonic() - started) * 1000, 1),
    )
    return response
