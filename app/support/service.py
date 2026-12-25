"""Answering one support question (ADR-0006, ADR-0012).

1. bound_order(): one read-only REPEATABLE READ transaction; the order-access check runs inside it.
2. Every tool runs on that BoundOrder (same snapshot, same order).
3. visible_evidence(): non-admins lose every admin-only item before anything is planned.
4. A planner chooses an intent and templates; 5. every template is rendered with its precondition checked.
   If the plan cannot be rendered, the deterministic plan is used; if even a state sentence cannot be
   rendered (unexpected data), STATUS_GENERIC is used. Nothing is ever guessed.
6. The response carries exactly the evidence the answer rests on, plus what was unavailable.

Logged: intent, templates, source, tools and latency - never the question text.
"""

import time
import uuid
from typing import Any

import structlog
from sqlalchemy.ext.asyncio import AsyncEngine

from app.auth.tokens import Principal
from app.support.context import bound_order
from app.support.planner import DeterministicPlanner, Plan, Planner, deterministic_plan
from app.support.schemas import AskResponse, EvidenceOut
from app.support.templates import TemplateError, render, with_sources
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


def _json_value(v: Any) -> Any:
    return v.isoformat() if hasattr(v, "isoformat") else v


async def answer_question(
    engine: AsyncEngine,
    order_id: uuid.UUID,
    question: str,
    principal: Principal,
    planner: Planner | None = None,
) -> AskResponse:
    started = time.monotonic()
    planner = planner or DeterministicPlanner()
    async with bound_order(engine, order_id, principal) as bound:
        evidence: list[Evidence] = []
        for tool in TOOLS.values():
            evidence.extend(await tool(bound))
    facts = visible_evidence(evidence, principal.role)

    plan = await planner.plan(question, facts)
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
        tools_called=list(TOOLS),
        unavailable=unavailable,
        source="deterministic",
        fallback_reason="llm_disabled",
    )
    log.info(
        "support_answered",
        order_id=str(order_id),
        role=principal.role,
        intent=response.intent,
        templates=response.template_ids,
        source=response.source,
        tools=response.tools_called,
        ms=round((time.monotonic() - started) * 1000, 1),
    )
    return response
