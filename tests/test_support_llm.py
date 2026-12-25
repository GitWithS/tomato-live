"""Milestone 4b: Gemini tool calling for POST /api/support/ask (ADR-0006, ADR-0012, ADR-0013).

Gemini is replaced by a fake HTTP transport (httpx.MockTransport): no network. The budget's clocks are
injected, so the minute window, cooldowns and the 08:00 UTC quota day are tested without waiting. The only
real time is the 8 s deadline test, scaled down to 0.4 s, whose bound is an upper limit, not a sleep.
"""

import asyncio
import itertools
import json
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from app.auth.tokens import Principal
from app.support import tools as support_tools
from app.support.context import bound_order
from app.support.llm import (
    MODEL_TEMPLATES,
    SYSTEM_PROMPT,
    TOOL_DEFINITIONS,
    CallBudget,
    GeminiPlanner,
    declared_evidence_for,
    quota_day,
)
from app.support.service import answer_question
from app.support.templates import TEMPLATES, render
from app.support.tools import TOOLS
from app.support.visibility import visible_evidence
from tests.conftest import make_settings
from tests.test_support import (
    accepted,
    assert_grounded,
    auth,
    contested,
    offered,
    placed,
    ready_order,
)

KEY = "test-gemini-key-not-real-9431"
QUESTION_MARKER = "zebra-question-5521"


# ---------- a fake Gemini ----------


def tool_call(name: str, call_id: str, arguments: str = "{}", **extra: Any) -> dict[str, Any]:
    return {"id": call_id, "type": "function", "function": {"name": name, "arguments": arguments}, **extra}


def choose(intent: str, templates: list[str], evidence: list[str], call_id: str = "c9") -> dict[str, Any]:
    args = json.dumps({"intent": intent, "template_ids": templates, "evidence_ids": evidence})
    return tool_call("choose_answer", call_id, args)


def assistant(*calls: dict[str, Any], **extra: Any) -> dict[str, Any]:
    return {"role": "assistant", "content": None, "tool_calls": list(calls), **extra}


def ok(message: dict[str, Any]) -> httpx.Response:
    return httpx.Response(200, json={"choices": [{"index": 0, "message": message}]})


class FakeGemini:
    """Answers each request with the next scripted step: a Response, or (delay_s, Response)."""

    def __init__(self, steps: list[Any] | Callable[[dict, int], Any]) -> None:
        self.steps = steps
        self.requests: list[dict[str, Any]] = []
        self.cancelled = 0

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        self.requests.append(
            {"body": body, "headers": dict(request.headers), "timeout": request.extensions.get("timeout")}
        )
        n = len(self.requests)
        step = self.steps(body, n) if callable(self.steps) else self.steps[n - 1]
        delay = 0.0
        if isinstance(step, tuple):
            delay, step = step
        try:
            if delay:
                await asyncio.sleep(delay)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        return step


def make_llm(fake: FakeGemini, budget: CallBudget | None = None, **overrides: Any) -> GeminiPlanner:
    settings = make_settings(gemini_api_key=KEY, **overrides)
    budget = budget or CallBudget(
        settings.support_llm_calls_per_minute,
        settings.support_llm_calls_per_day,
        settings.support_llm_quota_cooldown_seconds,
    )
    return GeminiPlanner(httpx.AsyncClient(transport=httpx.MockTransport(fake)), settings, budget)


def customer(actors) -> Principal:
    return Principal(id=uuid.UUID(actors["customers"][0]["id"]), role="customer")


async def ask_llm(db, actors, order_id, llm, question: str = "where is my order?") -> dict[str, Any]:
    body = await answer_question(db, order_id, question, customer(actors), llm=llm)
    return body.model_dump(mode="json")


def status_then_choose(intent: str, templates: list[str], evidence: list[str]) -> list[Any]:
    return [
        ok(assistant(tool_call("get_order_status", "c1"))),
        ok(assistant(choose(intent, templates, evidence))),
    ]


# ---------- the happy path ----------


async def test_a_genuine_round_trip_gives_an_llm_answer(world):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)  # PAID, waiting for the restaurant
    fake = FakeGemini(
        status_then_choose(
            "ORDER_STATUS", ["PLACED_AWAITING_RESTAURANT"], ["order.status", "order.payment_status"]
        )
    )
    body = await ask_llm(db, actors, order_id, make_llm(fake))
    assert body["source"] == "llm" and body["fallback_reason"] is None
    assert body["tools_called"] == ["get_order_status"]  # never choose_answer
    assert body["template_ids"] == ["PLACED_AWAITING_RESTAURANT"]
    assert body["answer"] == TEMPLATES["PLACED_AWAITING_RESTAURANT"].text
    assert len(fake.requests) == 2
    tool_message = fake.requests[1]["body"]["messages"][-1]
    assert tool_message["role"] == "tool" and tool_message["tool_call_id"] == "c1"
    assert {f["id"] for f in json.loads(tool_message["content"])} >= {"order.status", "order.payment_status"}
    assert_grounded(body)


async def test_the_api_uses_gemini_when_configured_and_4a_when_not(world):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    url, token = "/api/support/ask", actors["customers"][0]["token"]
    payload = {"order_id": str(order_id), "question": "where is my order?"}
    r = await c.post(url, json=payload, headers=auth(token))
    assert (r.json()["source"], r.json()["fallback_reason"]) == ("deterministic", "llm_disabled")

    app = c._transport.app
    fake = FakeGemini(
        status_then_choose(
            "ORDER_STATUS", ["PLACED_AWAITING_RESTAURANT"], ["order.status", "order.payment_status"]
        )
    )
    app.state.support_llm = make_llm(fake)
    try:
        r = await c.post(url, json=payload, headers=auth(token))
    finally:
        app.state.support_llm = None
    assert (r.json()["source"], r.json()["tools_called"]) == ("llm", ["get_order_status"])


# ---------- A. the call budget ----------


def three_rounds() -> list[Any]:
    return [
        ok(assistant(tool_call("get_order_status", "c1"))),
        ok(assistant(tool_call("get_order_tracking", "c2"))),
        ok(
            assistant(
                choose(
                    "ORDER_STATUS", ["PLACED_AWAITING_RESTAURANT"], ["order.status", "order.payment_status"]
                )
            )
        ),
    ]


async def test_a_three_call_question_uses_exactly_the_last_three_calls_of_the_day(world):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    budget = CallBudget(100, 3, 60)
    fake = FakeGemini(three_rounds())
    llm = make_llm(fake, budget)
    assert (await ask_llm(db, actors, order_id, llm))["source"] == "llm"
    assert (budget.day_used, budget.total_sent, len(fake.requests)) == (3, 3, 3)
    body = await ask_llm(db, actors, order_id, llm)
    assert (body["source"], body["fallback_reason"]) == ("deterministic", "budget_exhausted")
    assert len(fake.requests) == 3  # nothing more was sent


async def test_a_call_beyond_the_daily_budget_is_refused_before_sending(world):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    budget = CallBudget(100, 2, 60)  # enough to start (2), not for the 3rd round this model wants
    fake = FakeGemini(three_rounds())
    body = await ask_llm(db, actors, order_id, make_llm(fake, budget))
    assert (body["source"], body["fallback_reason"]) == ("deterministic", "budget_exhausted")
    assert (len(fake.requests), budget.day_used) == (2, 2)  # the 3rd was never sent
    assert body["template_ids"] == ["PLACED_AWAITING_RESTAURANT"]  # the 4a answer


async def test_a_question_does_not_start_with_fewer_than_two_calls_left(world):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    budget = CallBudget(100, 1, 60)
    fake = FakeGemini(three_rounds())
    body = await ask_llm(db, actors, order_id, make_llm(fake, budget))
    assert (body["fallback_reason"], len(fake.requests), budget.day_used) == ("budget_exhausted", 0, 0)


@pytest.mark.parametrize(
    ("per_minute", "per_day", "reason"), [(5, 100, "rate_limited"), (100, 7, "budget_exhausted")]
)
async def test_concurrent_questions_never_exceed_the_budget(world, per_minute, per_day, reason):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    budget = CallBudget(per_minute, per_day, 60)

    def script(body: dict, _n: int) -> Any:
        if body["messages"][-1]["role"] == "tool":
            return (
                0.02,
                ok(
                    assistant(
                        choose(
                            "ORDER_STATUS",
                            ["PLACED_AWAITING_RESTAURANT"],
                            ["order.status", "order.payment_status"],
                        )
                    )
                ),
            )
        return (0.02, ok(assistant(tool_call("get_order_status", "c1"))))

    fake = FakeGemini(script)
    llm = make_llm(fake, budget)
    results = await asyncio.gather(*(ask_llm(db, actors, order_id, llm) for _ in range(20)))
    limit = min(per_minute, per_day)
    assert len(fake.requests) <= limit and budget.total_sent == len(fake.requests)
    assert budget.day_used == len(fake.requests)
    assert sum(r["source"] == "llm" for r in results) <= limit // 2
    assert {r["fallback_reason"] for r in results if r["source"] != "llm"} <= {reason}


async def test_the_budget_is_process_local_and_the_app_quota_day_starts_at_0800_utc():
    now = [datetime(2026, 12, 26, 7, 59, tzinfo=UTC)]
    budget = CallBudget(1000, 2, 60, utcnow=lambda: now[0])
    await budget.reserve()
    await budget.reserve()
    assert await budget.available(1) == "budget_exhausted"
    assert await CallBudget(1000, 2, 60).available(1) is None  # a restarted process starts from zero
    now[0] = datetime(2026, 12, 26, 8, 0, tzinfo=UTC)  # our application day boundary
    assert await budget.available(1) is None
    assert quota_day(datetime(2026, 12, 26, 7, 59, tzinfo=UTC)) != quota_day(now[0])


async def test_the_minute_window_uses_the_monotonic_clock():
    mono = [1000.0]
    budget = CallBudget(2, 1000, 60, monotonic=lambda: mono[0])
    await budget.reserve()
    await budget.reserve()
    assert await budget.available(1) == "rate_limited"
    mono[0] += 60.01
    assert await budget.available(1) is None


# ---------- B. 429 ----------


async def test_a_429_is_never_retried_and_cooldowns_grow_without_assuming_recovery(world):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    mono = [5000.0]
    budget = CallBudget(1000, 1000, 60, monotonic=lambda: mono[0])
    responses: list[httpx.Response] = []

    def script(_body: dict, _n: int) -> Any:
        return responses.pop(0)

    fake = FakeGemini(script)
    llm = make_llm(fake, budget)
    responses.append(httpx.Response(429, json={"error": {"message": "quota"}}))
    body = await ask_llm(db, actors, order_id, llm)
    assert (body["fallback_reason"], len(fake.requests)) == ("quota", 1)  # one request, no retry

    assert (await ask_llm(db, actors, order_id, llm))["fallback_reason"] == "quota"
    assert len(fake.requests) == 1  # in the cooldown: nothing sent

    mono[0] += 61  # cooldown over, but the (daily) quota is still exhausted at Google
    responses.append(httpx.Response(429, json={"error": {"message": "quota"}}))
    assert (await ask_llm(db, actors, order_id, llm))["fallback_reason"] == "quota"
    assert len(fake.requests) == 2

    mono[0] += 61  # the second cooldown is 120 s, so this is still inside it
    assert (await ask_llm(db, actors, order_id, llm))["fallback_reason"] == "quota"
    assert len(fake.requests) == 2

    mono[0] += 60  # now past 120 s: quota is back
    responses.extend(
        status_then_choose(
            "ORDER_STATUS", ["PLACED_AWAITING_RESTAURANT"], ["order.status", "order.payment_status"]
        )
    )
    assert (await ask_llm(db, actors, order_id, llm))["source"] == "llm"
    responses.append(httpx.Response(429, json={}))
    await ask_llm(db, actors, order_id, llm)  # a success reset the cooldown to 60 s
    mono[0] += 61
    assert await budget.available(1) is None


async def test_provider_errors_and_network_errors_fall_back(world):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)

    def boom(_body: dict, _n: int) -> Any:
        raise httpx.ConnectError("no route")

    for fake, reason in (
        (FakeGemini([httpx.Response(503, json={})]), "provider_error"),
        (FakeGemini([httpx.Response(404, json={"error": "model not found"})]), "provider_error"),
        (FakeGemini(boom), "provider_error"),
        (FakeGemini([httpx.Response(200, content=b"not json")]), "invalid_model_output"),
    ):
        body = await ask_llm(db, actors, order_id, make_llm(fake))
        assert (body["source"], body["fallback_reason"]) == ("deterministic", reason)
        assert body["template_ids"] == ["PLACED_AWAITING_RESTAURANT"]


# ---------- C. one deadline for the whole conversation ----------


async def test_one_deadline_covers_every_call_and_cancels_the_one_in_flight(world):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    fake = FakeGemini(
        [
            (0.15, ok(assistant(tool_call("get_order_status", "c1")))),
            (0.15, ok(assistant(tool_call("get_order_tracking", "c2")))),
            (
                0.15,
                ok(
                    assistant(
                        choose(
                            "ORDER_STATUS",
                            ["PLACED_AWAITING_RESTAURANT"],
                            ["order.status", "order.payment_status"],
                        )
                    )
                ),
            ),
        ]
    )
    llm = make_llm(fake, support_llm_timeout_seconds=0.4)
    started = time.monotonic()
    body = await ask_llm(db, actors, order_id, llm)
    elapsed = time.monotonic() - started
    assert (body["source"], body["fallback_reason"]) == ("deterministic", "timeout")
    assert len(fake.requests) == 3 and fake.cancelled == 1  # the 3rd was cut off mid-flight
    assert elapsed < 0.4 + 0.25  # well before the 0.45 s three full calls would take, plus DB time
    reads = [r["timeout"]["read"] for r in fake.requests]
    assert reads[0] <= 0.4 and reads[1] < reads[0] and reads[2] < 0.15  # each got only what was left


# ---------- D. the strict tool protocol ----------


@pytest.mark.parametrize(
    ("steps", "reason", "sent"),
    [
        pytest.param(  # OUT_OF_SCOPE needs no evidence: only the ordering rule can reject it
            [ok(assistant(choose("OUT_OF_SCOPE", ["OUT_OF_SCOPE"], [])))],
            "invalid_model_output",
            1,
            id="choose-before-data",
        ),
        pytest.param(
            [
                ok(
                    assistant(
                        tool_call("get_order_status", "c1"), choose("ORDER_STATUS", ["STATUS_GENERIC"], [])
                    )
                )
            ],
            "invalid_model_output",
            1,
            id="choose-mixed-with-data",
        ),
        pytest.param(
            [
                ok(assistant(tool_call("get_order_status", "c1"))),
                ok(
                    assistant(
                        choose("ORDER_STATUS", ["STATUS_GENERIC"], [], "a"),
                        choose("ORDER_STATUS", ["STATUS_GENERIC"], [], "b"),
                    )
                ),
            ],
            "invalid_model_output",
            2,
            id="two-choose-answer",
        ),
        pytest.param(
            [ok(assistant(tool_call("drop_tables", "c1")))], "invalid_model_output", 1, id="unknown-tool"
        ),
        pytest.param(
            [ok(assistant(tool_call("get_order_status", "c1", json.dumps({"order_id": str(uuid.uuid4())}))))],
            "invalid_model_output",
            1,
            id="data-tool-with-arguments",
        ),
        pytest.param(
            [
                ok(assistant(tool_call("get_order_status", "c1"))),
                ok(assistant(tool_call("choose_answer", "c2", "{not json"))),
            ],
            "invalid_model_output",
            2,
            id="malformed-choose-arguments",
        ),
        pytest.param(
            [
                ok(assistant(tool_call("get_order_status", "c1"))),
                ok(
                    assistant(
                        tool_call(
                            "choose_answer",
                            "c2",
                            json.dumps(
                                {
                                    "intent": "ORDER_STATUS",
                                    "template_ids": ["STATUS_GENERIC"],
                                    "evidence_ids": [],
                                    "answer": "hi",
                                }
                            ),
                        )
                    )
                ),
            ],
            "invalid_model_output",
            2,
            id="extra-choose-field",
        ),
        pytest.param(
            [ok(assistant(tool_call("get_order_status", f"c{i}"))) for i in range(3)],
            "invalid_model_output",
            3,
            id="too-many-rounds",
        ),
        pytest.param(
            [ok({"role": "assistant", "content": "It is ready!"})], "no_tool_call", 1, id="text-only"
        ),
        pytest.param(
            [
                ok(assistant(tool_call("get_order_status", "c1"))),
                ok({"role": "assistant", "content": "Done."}),
            ],
            "invalid_model_output",
            2,
            id="text-after-data",
        ),
    ],
)
async def test_the_tool_protocol_is_strict(world, steps, reason, sent):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    fake = FakeGemini(steps)
    body = await ask_llm(db, actors, order_id, make_llm(fake))
    assert (body["source"], body["fallback_reason"]) == ("deterministic", reason)
    assert len(fake.requests) == sent
    assert body["template_ids"] == ["PLACED_AWAITING_RESTAURANT"]  # the 4a answer, unchanged


async def test_the_assistant_message_is_sent_back_unchanged_with_provider_fields(world):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    signed = tool_call(
        "get_order_status", "c1", extra_content={"google": {"thought_signature": "c2lnbmF0dXJlLWJ5dGVz"}}
    )
    first = assistant(signed, refusal=None, provider_note={"kept": [1, 2, 3]})
    fake = FakeGemini(
        [
            ok(first),
            ok(
                assistant(
                    choose(
                        "ORDER_STATUS",
                        ["PLACED_AWAITING_RESTAURANT"],
                        ["order.status", "order.payment_status"],
                    )
                )
            ),
        ]
    )
    body = await ask_llm(db, actors, order_id, make_llm(fake))
    assert body["source"] == "llm"
    sent_back = fake.requests[1]["body"]["messages"][2]
    assert sent_back == first  # semantic JSON equality: every field, including the thought signature


# ---------- the model's choice is validated ----------


@pytest.mark.parametrize(
    ("calls", "choice", "why"),
    [
        (["get_order_status"], ("ORDER_STATUS", ["NOT_A_TEMPLATE"], ["order.status"]), "unknown template"),
        (["get_order_status"], ("MAKE_STUFF_UP", ["STATUS_GENERIC"], ["order.status"]), "unknown intent"),
        (
            ["get_order_status"],
            ("ORDER_STATUS", ["DELIVERED"], ["order.status"]),
            "precondition: not delivered",
        ),
        (
            ["get_order_status"],
            ("ORDER_STATUS", ["STATUS_GENERIC"], ["dispatch.state"]),
            "evidence not given",
        ),
        (
            ["get_order_status"],
            ("ORDER_STATUS", ["READY_SEARCHING"], ["order.status"]),
            "needs uncalled tools",
        ),
    ],
)
async def test_an_invalid_choice_falls_back_to_the_real_state(world, calls, choice, why):
    c, actors, db, *_ = world
    order_id = await ready_order(c, actors, db)  # READY, searching for a rider
    steps = [ok(assistant(*(tool_call(n, f"c{i}") for i, n in enumerate(calls))))]
    steps.append(ok(assistant(choose(*choice))))
    body = await ask_llm(db, actors, order_id, make_llm(FakeGemini(steps)))
    assert (body["source"], body["fallback_reason"]) == ("deterministic", "invalid_model_output"), why
    assert body["template_ids"] == ["READY_SEARCHING"]
    assert "delivered" not in body["answer"].lower()


async def test_the_server_adds_what_the_question_asks_for_but_cannot_be_answered(world):
    c, actors, db, *_ = world
    order_id = await accepted(c, actors, db)
    fake = FakeGemini(
        status_then_choose("DELIVERY_TIME", ["ACCEPTED_PREPARING"], ["order.status", "order.accepted_at"])
    )
    body = await ask_llm(db, actors, order_id, make_llm(fake), "when will it arrive?")
    assert body["source"] == "llm"
    assert body["template_ids"] == ["ACCEPTED_PREPARING", "ETA_UNAVAILABLE"]
    assert body["unavailable"] == ["eta"]
    assert_grounded(body)


# ---------- E. the privacy boundary ----------


async def test_requests_to_gemini_carry_only_privacy_filtered_facts_of_this_order(world):
    c, actors, db, *_ = world
    order_id, r0, r1, r2 = await contested(world)  # a rejection with a reason, an expiry, an assignment
    other = await placed(c, actors, db)
    fake = FakeGemini(
        [
            ok(
                assistant(
                    tool_call("get_order_status", "c1"),
                    tool_call("get_order_tracking", "c2"),
                    tool_call("get_dispatch_history", "c3"),
                )
            ),
            ok(
                assistant(
                    choose(
                        "RIDER_ASSIGNMENT",
                        ["ASSIGNED_AWAITING_PICKUP"],
                        ["order.status", "dispatch.state", "dispatch.rider_id", "dispatch.assigned_at"],
                    )
                )
            ),
        ]
    )
    body = await ask_llm(db, actors, order_id, make_llm(fake), f"who is my rider? {QUESTION_MARKER}")
    assert body["source"] == "llm"
    sent = json.dumps([r["body"] for r in fake.requests])
    for secret in (r0["id"], r1["id"], "flat tyre", "distance_m", "offers_detail", "offered_rider_id",
                   str(other), "12.98", "77.6", KEY, actors["customers"][0]["token"]):  # fmt: skip
        assert secret not in sent, secret
    assert all(r["headers"]["authorization"] == f"Bearer {KEY}" for r in fake.requests)
    assert r2["id"] in sent  # the ASSIGNED rider is public (ADR-0011)


async def test_logs_never_contain_the_question_tool_results_key_or_provider_bodies(world, capfd):
    c, actors, db, *_ = world
    order_id, r0, *_ = await contested(world)
    secret_body = {"error": {"message": f"ECHO-PROVIDER-7781 {QUESTION_MARKER}"}}
    cases = [
        [
            ok(assistant(tool_call("get_dispatch_history", "c1"))),
            ok(assistant(choose("ORDER_STATUS", ["STATUS_GENERIC"], ["order.status"]))),
        ],
        [httpx.Response(500, json=secret_body)],
        [httpx.Response(429, json=secret_body)],
        [(0.3, ok(assistant(tool_call("get_order_status", "c1"))))],
    ]
    capfd.readouterr()
    for steps in cases:
        await ask_llm(
            db,
            actors,
            order_id,
            make_llm(FakeGemini(steps), support_llm_timeout_seconds=0.2),
            f"where {QUESTION_MARKER}?",
        )
    out, err = capfd.readouterr()
    logs = out + err
    assert '"support_llm"' in logs  # we did log each outcome...
    for secret in (QUESTION_MARKER, KEY, "ECHO-PROVIDER-7781", r0["id"], "declined"):  # ...but none of these
        assert secret not in logs, secret


# ---------- review corrections ----------


@pytest.mark.parametrize(
    "arguments",
    [
        pytest.param(
            {"intent": {"x": 1}, "template_ids": ["PLACED_AWAITING_RESTAURANT"], "evidence_ids": []},
            id="object-intent",
        ),
        pytest.param(
            {"intent": ["ORDER_STATUS"], "template_ids": ["PLACED_AWAITING_RESTAURANT"], "evidence_ids": []},
            id="list-intent",
        ),
        pytest.param(
            {"intent": "ORDER_STATUS", "template_ids": [{"id": "DELIVERED"}], "evidence_ids": []},
            id="object-in-template-ids",
        ),
        pytest.param(
            {"intent": "ORDER_STATUS", "template_ids": [["DELIVERED"]], "evidence_ids": []},
            id="list-in-template-ids",
        ),
        pytest.param(
            {"intent": "ORDER_STATUS", "template_ids": "DELIVERED", "evidence_ids": []},
            id="string-template-ids",
        ),
        pytest.param(
            {"intent": "ORDER_STATUS", "template_ids": ["STATUS_GENERIC"], "evidence_ids": [{"a": 1}]},
            id="object-in-evidence-ids",
        ),
    ],
)
async def test_malformed_choice_types_never_cause_a_500(world, arguments):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    fake = FakeGemini(
        [
            ok(assistant(tool_call("get_order_status", "c1"))),
            ok(assistant(tool_call("choose_answer", "c2", json.dumps(arguments)))),
        ]
    )
    app = c._transport.app
    app.state.support_llm = make_llm(fake)
    try:
        r = await c.post(
            "/api/support/ask",
            json={"order_id": str(order_id), "question": "where is my order?"},
            headers=auth(actors["customers"][0]["token"]),
        )
    finally:
        app.state.support_llm = None
    assert r.status_code == 200, r.text
    body = r.json()
    assert (body["source"], body["fallback_reason"]) == ("deterministic", "invalid_model_output")
    assert body["template_ids"] == ["PLACED_AWAITING_RESTAURANT"]


def test_unavailable_templates_are_not_in_the_models_catalogue():
    choose_tool = next(t for t in TOOL_DEFINITIONS if t["function"]["name"] == "choose_answer")
    selectable = choose_tool["function"]["parameters"]["properties"]["template_ids"]["items"]["enum"]
    assert selectable == list(MODEL_TEMPLATES)
    for server_only in ("ETA_UNAVAILABLE", "DELAY_CAUSE_UNAVAILABLE"):
        assert server_only not in selectable and server_only not in SYSTEM_PROMPT


@pytest.mark.parametrize("server_only", ["ETA_UNAVAILABLE", "DELAY_CAUSE_UNAVAILABLE"])
async def test_a_status_question_never_gets_an_unsolicited_unavailable_statement(world, server_only):
    c, actors, db, *_ = world
    order_id = await accepted(c, actors, db)
    evidence = ["order.status", "order.accepted_at"]
    fake = FakeGemini(status_then_choose("ORDER_STATUS", ["ACCEPTED_PREPARING", server_only], evidence))
    body = await ask_llm(db, actors, order_id, make_llm(fake), "where is my order?")
    assert (body["source"], body["fallback_reason"]) == ("deterministic", "invalid_model_output")
    assert body["template_ids"] == ["ACCEPTED_PREPARING"] and body["unavailable"] == []
    assert TEMPLATES[server_only].text not in body["answer"]

    # A valid choice for the same question: the server adds nothing it was not asked for.
    ok_fake = FakeGemini(status_then_choose("ORDER_STATUS", ["ACCEPTED_PREPARING"], evidence))
    body = await ask_llm(db, actors, order_id, make_llm(ok_fake), "where is my order?")
    assert (body["source"], body["template_ids"], body["unavailable"]) == ("llm", ["ACCEPTED_PREPARING"], [])


@pytest.mark.parametrize(
    ("declared", "why"),
    [
        (["order.status"], "missing: payment_status not declared"),
        (["order.status", "order.payment_status", "order.created_at"], "extra: declared but not used"),
        (["order.status", "order.payment_status", "order.secret_field"], "fabricated: never given"),
        (["order.status", "order.status", "order.payment_status"], "duplicated"),
        ([], "nothing declared"),
    ],
)
async def test_declared_evidence_must_be_exactly_what_the_templates_rest_on(world, declared, why):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    fake = FakeGemini(status_then_choose("ORDER_STATUS", ["PLACED_AWAITING_RESTAURANT"], declared))
    body = await ask_llm(db, actors, order_id, make_llm(fake))
    assert (body["source"], body["fallback_reason"]) == ("deterministic", "invalid_model_output"), why


async def test_an_unexpected_exception_falls_back_without_logging_its_message(world, monkeypatch, capfd):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    llm = make_llm(FakeGemini([]))

    async def explode(question, tool_facts):
        raise RuntimeError(f"SECRET-DETAIL-3317 {question}")

    monkeypatch.setattr(llm, "plan", explode)
    app = c._transport.app
    app.state.support_llm = llm
    capfd.readouterr()
    try:
        r = await c.post(
            "/api/support/ask",
            json={"order_id": str(order_id), "question": f"where is my order {QUESTION_MARKER}?"},
            headers=auth(actors["customers"][0]["token"]),
        )
    finally:
        app.state.support_llm = None
    assert r.status_code == 200, r.text
    body = r.json()
    assert (body["source"], body["fallback_reason"]) == ("deterministic", "internal_error")
    assert body["template_ids"] == ["PLACED_AWAITING_RESTAURANT"]
    out, err = capfd.readouterr()
    assert '"support_llm_failed"' in out + err and '"RuntimeError"' in out + err  # the type only...
    assert "SECRET-DETAIL-3317" not in out + err and QUESTION_MARKER not in out + err  # ...not the message


async def test_an_exception_while_rendering_the_model_choice_also_falls_back(world, monkeypatch):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    evidence = ["order.status", "order.payment_status"]
    fake = FakeGemini(status_then_choose("ORDER_STATUS", ["PLACED_AWAITING_RESTAURANT"], evidence))

    def broken(*_args, **_kwargs):
        raise KeyError("unexpected")

    monkeypatch.setattr("app.support.service._render_model_plan", broken)
    body = await ask_llm(db, actors, order_id, make_llm(fake))
    assert (body["source"], body["fallback_reason"]) == ("deterministic", "internal_error")
    assert body["template_ids"] == ["PLACED_AWAITING_RESTAURANT"]


async def test_cancellation_is_not_swallowed_by_the_exception_boundary(world, monkeypatch):
    c, actors, db, *_ = world
    order_id = await placed(c, actors, db)
    llm = make_llm(FakeGemini([]))

    async def cancelled(question, tool_facts):
        raise asyncio.CancelledError

    monkeypatch.setattr(llm, "plan", cancelled)
    with pytest.raises(asyncio.CancelledError):
        await answer_question(db, order_id, "where is my order?", customer(actors), llm=llm)


# ---------- final checks: declared evidence vs rendering; server-added unavailable statements ----------


def _scenario_facts(status, payment, state, attempts, rider, reason) -> dict:
    """Facts holding EVERY evidence id any template refers to, with values from one scenario."""
    ev = support_tools.Evidence
    referenced = {e for t in TEMPLATES for e in (*TEMPLATES[t].uses, *TEMPLATES[t].slots.values())}
    facts = {e: ev(e, "x", "test", f"shown-{e}") for e in referenced}
    facts["order.status"] = ev("order.status", status, "test", status.lower())
    facts["order.payment_status"] = ev("order.payment_status", payment, "test")
    facts["dispatch.state"] = ev("dispatch.state", state, "test")
    facts["dispatch.attempts"] = ev("dispatch.attempts", attempts, "test", str(attempts))
    if not rider:
        facts.pop("dispatch.rider_id")
    if not reason:
        facts.pop("order.cancel_reason")
    return facts


SCENARIOS = list(
    itertools.product(
        ("PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"),
        ("PENDING", "PAID"),
        ("NOT_STARTED", "SEARCHING", "OFFERED", "ASSIGNED"),
        (0, 2),
        (True, False),
        (True, False),
    )
)


@pytest.mark.parametrize("template_id", list(TEMPLATES))
def test_declared_evidence_matches_rendering_for_every_template(template_id):
    """For each template: in EVERY scenario where its precondition holds, rendering rests on exactly the
    evidence the model is told to declare (declared_evidence_for). Duplicates in rendering are harmless:
    the service compares sets."""
    matched = 0
    for scenario in SCENARIOS:
        facts = _scenario_facts(*scenario)
        if not TEMPLATES[template_id].when(facts):
            continue
        _, used = render(template_id, facts)
        assert set(used) == set(declared_evidence_for(template_id)), (template_id, scenario, used)
        matched += 1
    assert matched > 0, f"{template_id}: no scenario satisfies its precondition"


async def test_declared_evidence_matches_rendering_with_real_order_data(world):
    """The same check on facts read from real orders, for every template the server actually uses."""
    c, actors, db, *_ = world
    contested_order = (await contested(world))[0]  # first: it needs riders 0-2 free
    orders = [
        contested_order,
        await placed(c, actors, db, paid=False),
        await placed(c, actors, db),
        await accepted(c, actors, db),
        await ready_order(c, actors, db),
        await offered(world),
    ]
    questions = (
        "where is my order?",
        "who is my rider?",
        "why no rider yet?",
        "was I charged?",
        "why is it late?",
        "when will it arrive?",
        "was it cancelled?",
        "write me a poem",
    )
    admin = Principal(id=uuid.uuid4(), role="admin")
    checked: set[str] = set()
    for order_id in orders:
        async with bound_order(db, order_id, admin) as bound:
            items = [e for tool in TOOLS.values() for e in await tool(bound)]
        facts = visible_evidence(items, "admin")
        for question in questions:
            body = await answer_question(db, order_id, question, admin)
            for template_id in body.template_ids:
                _, used = render(template_id, facts)
                assert set(used) == set(declared_evidence_for(template_id)), (template_id, used)
                checked.add(template_id)
    assert len(checked) >= 12, sorted(checked)


async def test_a_valid_eta_question_gets_the_server_added_eta_statement(world):
    c, actors, db, *_ = world
    order_id = await accepted(c, actors, db)
    fake = FakeGemini(
        status_then_choose("DELIVERY_TIME", ["ACCEPTED_PREPARING"], ["order.status", "order.accepted_at"])
    )
    body = await ask_llm(db, actors, order_id, make_llm(fake), "when will it arrive?")
    assert (body["source"], body["template_ids"]) == ("llm", ["ACCEPTED_PREPARING", "ETA_UNAVAILABLE"])
    assert body["unavailable"] == ["eta"] and TEMPLATES["ETA_UNAVAILABLE"].text in body["answer"]
    assert TEMPLATES["DELAY_CAUSE_UNAVAILABLE"].text not in body["answer"]


async def test_a_valid_delay_question_gets_the_server_added_delay_cause_statement(world):
    c, actors, db, *_ = world
    order_id = await accepted(c, actors, db)
    fake = FakeGemini(
        status_then_choose("DELAY_REASON", ["ACCEPTED_PREPARING"], ["order.status", "order.accepted_at"])
    )
    body = await ask_llm(db, actors, order_id, make_llm(fake), "why is my order late?")
    assert (body["source"], body["template_ids"]) == (
        "llm",
        ["ACCEPTED_PREPARING", "DELAY_CAUSE_UNAVAILABLE"],
    )
    assert (
        body["unavailable"] == ["delay_cause"] and TEMPLATES["DELAY_CAUSE_UNAVAILABLE"].text in body["answer"]
    )
    assert TEMPLATES["ETA_UNAVAILABLE"].text not in body["answer"]


async def test_a_question_asking_both_gets_both_statements(world):
    c, actors, db, *_ = world
    order_id = await accepted(c, actors, db)
    fake = FakeGemini(
        status_then_choose("DELAY_REASON", ["ACCEPTED_PREPARING"], ["order.status", "order.accepted_at"])
    )
    body = await ask_llm(db, actors, order_id, make_llm(fake), "it's late, when will it arrive?")
    assert body["source"] == "llm" and body["unavailable"] == ["delay_cause", "eta"]
    assert body["template_ids"] == ["ACCEPTED_PREPARING", "DELAY_CAUSE_UNAVAILABLE", "ETA_UNAVAILABLE"]


@pytest.mark.parametrize(
    ("question", "intent", "templates", "evidence"),
    [
        ("where is my order?", "ORDER_STATUS", ["ACCEPTED_PREPARING"], ["order.status", "order.accepted_at"]),
        ("was my payment received?", "PAYMENT", ["PAYMENT_CONFIRMED"], ["order.payment_status"]),
        ("was it cancelled?", "CANCELLATION", ["NOT_CANCELLED"], ["order.status"]),
        ("write me a poem", "OUT_OF_SCOPE", ["OUT_OF_SCOPE"], []),
    ],
)
async def test_unrelated_questions_get_neither_unavailable_statement(
    world, question, intent, templates, evidence
):
    c, actors, db, *_ = world
    order_id = await accepted(c, actors, db)
    body = await ask_llm(
        db, actors, order_id, make_llm(FakeGemini(status_then_choose(intent, templates, evidence))), question
    )
    assert (body["source"], body["template_ids"], body["unavailable"]) == ("llm", templates, [])
    for server_only in ("ETA_UNAVAILABLE", "DELAY_CAUSE_UNAVAILABLE"):
        assert TEMPLATES[server_only].text not in body["answer"]
