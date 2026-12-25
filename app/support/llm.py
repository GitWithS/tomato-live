"""Gemini tool calling for support answers (ADR-0006, ADR-0013).

Gemini (OpenAI-compatible API) genuinely calls our read-only data tools and then CHOOSES an intent and
templates through `choose_answer`. It never writes text: the service renders, re-checks every precondition
and every evidence reference, and falls back to the deterministic 4a answer on ANY failure.

Data: the tools have already run in the 4a snapshot (the database connection is released before Gemini is
contacted). When the model calls a tool, it receives that tool's facts AFTER the 4a privacy filter.

Safeguards (process-local; they reset on restart and are not shared between processes):
- CallBudget: every outgoing request is reserved BEFORE it is sent, under an asyncio.Lock, against
  `calls_per_minute` (a 60 s window on the monotonic clock) and `calls_per_day` (our own application quota
  day, starting 08:00 UTC on the wall clock - NOT Google's exact reset). These do not guarantee that we stay
  within Google's quota (the key may be used elsewhere, counters restart with the process).
- 429: deterministic answer, no retry, and a cooldown on the monotonic clock (60 s, doubling per consecutive
  429 up to 900 s, reset by a success). A cooldown does not assume a daily quota has recovered.
- One deadline (monotonic) for the whole conversation: the in-flight request is cancelled when it expires,
  and each request's own timeout is only the time remaining.
Never logged: the question, tool results, request/response bodies, the API key.
"""

import asyncio
import json
import logging
import time
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any

import httpx
import structlog

from app.core.config import Settings
from app.support.intents import INTENTS
from app.support.planner import Plan
from app.support.templates import TEMPLATES
from app.support.tools import TOOLS, Evidence

log = structlog.get_logger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)  # its INFO lines are not ours to emit

DATA_TOOLS = tuple(TOOLS)  # get_order_status, get_order_tracking, get_dispatch_history
ANSWER_TOOL = "choose_answer"
MAX_CALLS_PER_QUESTION = 3
MIN_CALLS_TO_START = 2  # the minimum for a genuine round trip (a data-tool round + choose_answer)
MAX_TEMPLATES = 6
# Statements of what cannot be answered yet are the SERVER's: added only by the question-specific rules,
# never selectable by the model (it would otherwise add an unsolicited "can't estimate" to any answer).
SERVER_ONLY_TEMPLATES = ("ETA_UNAVAILABLE", "DELAY_CAUSE_UNAVAILABLE")
MODEL_TEMPLATES = tuple(t for t in TEMPLATES if t not in SERVER_ONLY_TEMPLATES)
MAX_COOLDOWN_SECONDS = 900.0
QUOTA_DAY_STARTS_AT = timedelta(hours=8)  # our application quota day: 08:00 UTC to 08:00 UTC
MIN_REQUEST_SECONDS = 0.05  # do not start a request with less time than this left


class LLMUnavailable(Exception):
    """No (further) model call may or could be made. `reason` becomes the fallback_reason."""

    def __init__(self, reason: str, status: int | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.status = status


class ProtocolViolation(Exception):
    """The model did not follow the tool protocol. `reason` is no_tool_call or invalid_model_output."""

    def __init__(self, reason: str, detail: str) -> None:
        super().__init__(detail)
        self.reason = reason


def quota_day(now_utc: datetime) -> date:
    return (now_utc - QUOTA_DAY_STARTS_AT).date()


class CallBudget:
    """Per-process limits on outgoing Gemini requests. Reserve BEFORE sending; refused = not sent."""

    def __init__(
        self,
        per_minute: int,
        per_day: int,
        cooldown_seconds: float,
        *,
        monotonic: Callable[[], float] = time.monotonic,
        utcnow: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.per_minute = per_minute
        self.per_day = per_day
        self._monotonic = monotonic
        self._utcnow = utcnow
        self._base_cooldown = cooldown_seconds
        self._next_cooldown = cooldown_seconds
        self._cooldown_until: float | None = None
        self._sent_at: deque[float] = deque()
        self._day: date | None = None
        self.day_used = 0
        self.total_sent = 0
        self._lock = asyncio.Lock()

    def _refresh(self) -> None:
        today = quota_day(self._utcnow())
        if today != self._day:
            self._day, self.day_used = today, 0
        cutoff = self._monotonic() - 60.0
        while self._sent_at and self._sent_at[0] <= cutoff:
            self._sent_at.popleft()

    def _refusal(self, needed: int) -> str | None:
        if self._cooldown_until is not None and self._monotonic() < self._cooldown_until:
            return "quota"
        if self.per_day - self.day_used < needed:
            return "budget_exhausted"
        if self.per_minute - len(self._sent_at) < needed:
            return "rate_limited"
        return None

    async def available(self, needed: int) -> str | None:
        """None if `needed` more calls could be made right now, else the refusal reason (nothing reserved)."""
        async with self._lock:
            self._refresh()
            return self._refusal(needed)

    async def reserve(self) -> None:
        """Count one request that is about to be sent, or raise LLMUnavailable (and send nothing)."""
        async with self._lock:
            self._refresh()
            refusal = self._refusal(1)
            if refusal is not None:
                raise LLMUnavailable(refusal)
            self._sent_at.append(self._monotonic())
            self.day_used += 1
            self.total_sent += 1

    def record_quota_error(self) -> None:
        self._cooldown_until = self._monotonic() + self._next_cooldown
        self._next_cooldown = min(self._next_cooldown * 2, MAX_COOLDOWN_SECONDS)

    def record_success(self) -> None:
        self._next_cooldown = self._base_cooldown


def declared_evidence_for(template_id: str) -> tuple[str, ...]:
    """The evidence a template rests on, as shown to the model: its `uses` and its slots' evidence."""
    template = TEMPLATES[template_id]
    return tuple(dict.fromkeys((*template.uses, *template.slots.values())))


@dataclass(frozen=True)
class LLMOutcome:
    plan: Plan | None  # the model's choice, not yet rendered (None = use the deterministic answer)
    declared_evidence: frozenset[str]  # the evidence_ids the model declared (checked by the service)
    tools_called: list[str]  # data tools the model requested, in order, without duplicates
    given_ids: frozenset[str]  # evidence ids the model was actually given by tools it called
    reason: str | None  # the fallback reason when plan is None
    calls: int  # requests sent for this question


def _tool(name: str, description: str, parameters: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": "function",
        "function": {"name": name, "description": description, "parameters": parameters},
    }


NO_PARAMETERS = {"type": "object", "properties": {}, "additionalProperties": False}
TOOL_DEFINITIONS = [
    _tool("get_order_status", "Status, payment status and timestamps of the order.", NO_PARAMETERS),
    _tool(
        "get_order_tracking", "Dispatch state, assigned rider and latest event of the order.", NO_PARAMETERS
    ),
    _tool("get_dispatch_history", "How many riders were asked, declined or timed out.", NO_PARAMETERS),
    _tool(
        ANSWER_TOOL,
        "Final step: choose the answer. Call it alone, only after data tools have returned results.",
        {
            "type": "object",
            "properties": {
                "intent": {"type": "string", "enum": list(INTENTS)},
                "template_ids": {
                    "type": "array",
                    "items": {"type": "string", "enum": list(MODEL_TEMPLATES)},
                    "minItems": 1,
                    "maxItems": MAX_TEMPLATES,
                },
                "evidence_ids": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["intent", "template_ids", "evidence_ids"],
            "additionalProperties": False,
        },
    ),
]
SYSTEM_PROMPT = (
    "You help answer a customer-support question about ONE food order. You never write the answer "
    "yourself. First call the data tools you need (they take no arguments; they are already bound to the "
    "order). Then call choose_answer ALONE with: the intent, the ids of the templates (in order) whose "
    "sentences answer the question truthfully given the facts, and evidence_ids: EXACTLY the evidence ids "
    "listed in brackets for the templates you chose, all of which must have come from your tool results. "
    "Only choose templates whose meaning matches the facts. Never estimate a delivery time or give a reason "
    "for a delay: the server adds those statements itself. Templates:\n"
    + "\n".join(
        f"{t}: {TEMPLATES[t].text} [evidence: {', '.join(declared_evidence_for(t)) or 'none'}]"
        for t in MODEL_TEMPLATES
    )
)


def _arguments(tool_call: dict[str, Any]) -> Any:
    raw = tool_call["function"].get("arguments")
    if raw in (None, ""):
        return {}
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, str):
        raise ProtocolViolation("invalid_model_output", "arguments are not a JSON string")
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise ProtocolViolation("invalid_model_output", "arguments are not valid JSON") from exc


def _tool_name(tool_call: Any) -> str:
    if (
        not isinstance(tool_call, dict)
        or not isinstance(tool_call.get("id"), str)
        or not isinstance(tool_call.get("function"), dict)
        or not isinstance(tool_call["function"].get("name"), str)
    ):
        raise ProtocolViolation("invalid_model_output", "malformed tool call")
    return tool_call["function"]["name"]


def _parse_choice(tool_call: dict[str, Any], given: Mapping[str, Evidence]) -> tuple[Plan, frozenset[str]]:
    """Types are checked BEFORE any membership test or set(), so malformed output can never raise."""
    args = _arguments(tool_call)
    if not isinstance(args, dict) or set(args) != {"intent", "template_ids", "evidence_ids"}:
        raise ProtocolViolation("invalid_model_output", "choose_answer needs exactly its three fields")
    intent, template_ids, evidence_ids = args["intent"], args["template_ids"], args["evidence_ids"]
    if not isinstance(intent, str) or intent not in INTENTS:
        raise ProtocolViolation("invalid_model_output", "unknown intent")
    if (
        not isinstance(template_ids, list)
        or not 1 <= len(template_ids) <= MAX_TEMPLATES
        or not all(isinstance(t, str) for t in template_ids)
        or len(set(template_ids)) != len(template_ids)
        or any(t not in MODEL_TEMPLATES for t in template_ids)  # unknown, or server-only
    ):
        raise ProtocolViolation("invalid_model_output", "invalid template_ids")
    if (
        not isinstance(evidence_ids, list)
        or not all(isinstance(e, str) for e in evidence_ids)
        or len(set(evidence_ids)) != len(evidence_ids)
        or any(e not in given for e in evidence_ids)
    ):
        raise ProtocolViolation("invalid_model_output", "evidence_ids the model was not given")
    return Plan(intent, tuple(template_ids)), frozenset(evidence_ids)


def _facts_for_model(facts: Mapping[str, Evidence]) -> str:
    """Only id, value and display of facts that already passed the 4a privacy filter."""
    return json.dumps(
        [
            {
                "id": e.id,
                "value": e.value.isoformat() if hasattr(e.value, "isoformat") else e.value,
                "display": e.display,
            }
            for e in facts.values()
        ],
        default=str,
    )


class GeminiPlanner:
    def __init__(self, http: httpx.AsyncClient, settings: Settings, budget: CallBudget) -> None:
        assert settings.gemini_api_key is not None
        self._http = http
        self._key = settings.gemini_api_key
        self._model = settings.support_llm_model
        self._url = settings.support_llm_base_url.rstrip("/") + "/chat/completions"
        self._timeout = settings.support_llm_timeout_seconds
        self.budget = budget

    async def _call(self, messages: list[dict[str, Any]], deadline: float) -> dict[str, Any]:
        loop = asyncio.get_running_loop()
        remaining = deadline - loop.time()
        if remaining < MIN_REQUEST_SECONDS:
            raise LLMUnavailable("timeout")
        await self.budget.reserve()  # counted before sending; a refusal sends nothing
        body = {"model": self._model, "messages": messages, "tools": TOOL_DEFINITIONS, "tool_choice": "auto"}
        try:
            response = await self._http.post(
                self._url,
                json=body,
                headers={"Authorization": f"Bearer {self._key.get_secret_value()}"},
                timeout=httpx.Timeout(remaining),
            )
        except httpx.TimeoutException as exc:
            raise LLMUnavailable("timeout") from exc
        except httpx.HTTPError as exc:
            raise LLMUnavailable("provider_error") from exc
        if response.status_code == 429:
            self.budget.record_quota_error()
            raise LLMUnavailable("quota", 429)
        if response.status_code != 200:
            raise LLMUnavailable("provider_error", response.status_code)
        self.budget.record_success()
        try:
            message = response.json()["choices"][0]["message"]
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise ProtocolViolation("invalid_model_output", "unexpected response shape") from exc
        if not isinstance(message, dict):
            raise ProtocolViolation("invalid_model_output", "message is not an object")
        return message

    async def plan(self, question: str, tool_facts: Mapping[str, Mapping[str, Evidence]]) -> LLMOutcome:
        started = time.monotonic()
        tools_called: list[str] = []
        given: dict[str, Evidence] = {}
        calls = 0
        status: int | None = None
        refusal = await self.budget.available(MIN_CALLS_TO_START)
        if refusal is not None:
            return self._done(None, tools_called, given, refusal, calls, status, started)

        messages: list[dict[str, Any]] = [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": question},
        ]
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._timeout
        try:
            async with asyncio.timeout_at(deadline):  # cancels the in-flight request when it expires
                while True:
                    if calls >= MAX_CALLS_PER_QUESTION:
                        raise ProtocolViolation("invalid_model_output", "too many rounds")
                    calls += 1
                    message = await self._call(messages, deadline)
                    tool_calls = message.get("tool_calls") or []
                    if not isinstance(tool_calls, list):
                        raise ProtocolViolation("invalid_model_output", "tool_calls is not a list")
                    if not tool_calls:
                        reason = "invalid_model_output" if given or tools_called else "no_tool_call"
                        raise ProtocolViolation(reason, "answered without a tool call")
                    names = [_tool_name(tc) for tc in tool_calls]
                    if ANSWER_TOOL in names:
                        if len(tool_calls) != 1:
                            raise ProtocolViolation("invalid_model_output", "choose_answer mixed or repeated")
                        if not tools_called:
                            raise ProtocolViolation("invalid_model_output", "choose_answer before any data")
                        choice, declared = _parse_choice(tool_calls[0], given)
                        return self._done(choice, tools_called, given, None, calls, status, started, declared)
                    if any(name not in DATA_TOOLS for name in names):
                        raise ProtocolViolation("invalid_model_output", "unknown tool")
                    messages.append(message)  # the assistant message exactly as received
                    for tool_call, name in zip(tool_calls, names, strict=True):
                        if _arguments(tool_call) != {}:
                            raise ProtocolViolation("invalid_model_output", "data tools take no arguments")
                        facts = tool_facts[name]
                        given.update(facts)
                        if name not in tools_called:
                            tools_called.append(name)
                        messages.append(
                            {
                                "role": "tool",
                                "tool_call_id": tool_call["id"],
                                "name": name,
                                "content": _facts_for_model(facts),
                            }
                        )
        except TimeoutError:
            return self._done(None, tools_called, given, "timeout", calls, status, started)
        except LLMUnavailable as exc:
            return self._done(None, tools_called, given, exc.reason, calls, exc.status, started)
        except ProtocolViolation as exc:
            log.info("support_llm_protocol", detail=str(exc))  # our own fixed text, never model content
            return self._done(None, tools_called, given, exc.reason, calls, status, started)

    def _done(
        self,
        plan: Plan | None,
        tools_called: list[str],
        given: Mapping[str, Evidence],
        reason: str | None,
        calls: int,
        status: int | None,
        started: float,
        declared: frozenset[str] = frozenset(),
    ) -> LLMOutcome:
        log.info(
            "support_llm",
            model=self._model,
            outcome="choice" if plan is not None else "fallback",
            reason=reason,
            provider_status=status,
            calls=calls,
            day_used=self.budget.day_used,
            ms=round((time.monotonic() - started) * 1000, 1),
        )
        return LLMOutcome(plan, declared, list(tools_called), frozenset(given), reason, calls)
