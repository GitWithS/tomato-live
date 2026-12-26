# CLAUDE.md — Tomato Live

**Tomato Live — Intelligent Delivery Orchestration Engine.**
Correct by construction. Intelligent by design. Load-tested locally, with correctness verified under
sustained workloads.

> **Note (26 Dec 2026):** parts of this file describe the original plan. Where it differs from the code, the
> code, the ADRs in `docs/DECISIONS.md` and the README are authoritative. Corrected below: no Groq provider
> (Gemini only, ADR-0013), deployment on an Azure for Students VM (ADR-0015), no deployment profiles, idle
> quiet mode or batching flag, and benchmark evidence in `docs/loadtest/` (not `reports/`).


Read this file and `docs/STATUS.md` at the start of every session. Architecture is FROZEN; changing anything
below needs a new entry in `docs/DECISIONS.md` approved by the human author.

## 0. Workflow rules (mandatory)
- The human author creates every file, runs every command and makes every commit. AI only suggests code.
- Never fabricate test results, benchmarks or metrics. Benchmark evidence in `docs/loadtest/` comes only from real runs.
- Zero budget: never add paid services, paid API keys or anything that enables billing.

## 1. Frozen API contract (never rename paths, keys or headers)
- `POST /api/orders` (requires `Idempotency-Key`) · `POST /api/orders/:id/status` · `GET /api/orders/:id`
- `POST /api/riders/:id/location` · `POST /api/riders/:id/offers/:offerId/accept`
- `GET /api/orders/:id/track` (SSE) · OpenAPI UI at `/docs`
- Test hooks, EXACT shapes:
  - `POST /api/eval/actors` `{"riders","restaurants","customers","near":{"lat","lng"},"rider_capacity"}` →
    `{"riders":[{"id","token","capacity"}],"restaurants":[{"id","token"}],"customers":[{"id","token"}]}`;
    enabled only when `EVAL_ENABLED=true`; never creates admins.
  - `GET /api/riders/:id/offers` → `{"offers":[{"offer_id","order_id"}]}` (extra keys allowed).
  - `POST /api/payments/webhook`, header `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret,"<t>.<raw body>")>`,
    body `{"id","type":"payment.succeeded","data":{"order_id","amount"}}`.
- Order JSON always has `id`, `status`, `total`. Statuses: PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED,
  CANCELLED. No ASSIGNED status: assignment = `rider_id` + derived `dispatch` object.

## 2. Errors
Every non-2xx: `{"error":{"code":"UPPER_SNAKE","message":"...","details":{},"request_id":"..."}}`.
- `ApiError` = expected business/client rejection (4xx), counted as business activity, never as corruption.
- `InvariantViolation` = a guarded write affected ≠ 1 row after locks + validation → rollback, 500
  `INTERNAL_INVARIANT`, ERROR log, metric. Expected count: 0.

## 3. Concurrency invariants
1. Postgres decides; Redis accelerates. No correctness decision depends on Redis.
2. Lock order: orders (ascending id) → dispatch_offers → riders (max ONE rider row per tx) → jobs.
3. Acquire locks FIRST, then read `clock_timestamp()` once as `t`. Never `now()` for expiry/presence decisions.
4. Accept wins iff `PENDING AND t < expires_at`; timeout wins iff `PENDING AND t >= expires_at`; an early
   timeout job reschedules itself.
5. Constraints: one PENDING and one ACCEPTED offer per order (partial unique indexes);
   `CHECK (status <> 'ACCEPTED' OR (responded_at IS NOT NULL AND responded_at < expires_at))`;
   `CHECK (active_load >= 0 AND reserved >= 0 AND active_load + reserved <= capacity)`;
   one succeeded payment per order.
6. Guarded UPDATEs use `must_affect_one()`. State change + `order_events` row + job enqueue = ONE transaction;
   `order_events.seq = orders.event_seq + 1` under the order lock.
7. Dispatch never runs inside an HTTP request; handlers only enqueue jobs.

## 4. Presence and dispatch
- Presence authority = Postgres (`status`, `last_seen_at`); ping uses `GREATEST(last_seen_at, clock_timestamp())`;
  sweeper marks OFFLINE after 60 s. Redis GEO holds positions only; Lua drops out-of-order pings.
- Offline sweeps do not remove GEO entries. Offline-offer cancellation re-checks the rider is still OFFLINE.
- Eligible = ONLINE (official 60 s rule) AND `active_load + reserved < capacity`. Per-order cooldown only.
- Wording: "nearest eligible rider in the observed candidate snapshot, with transactional revalidation".
- No order batching (not implemented).

## 5. Job queue
- Claim in its OWN short transaction, then commit (releasing the job-row lock) before any domain work:
  `WITH c AS (SELECT id FROM jobs WHERE <available> ORDER BY run_at, id LIMIT n FOR UPDATE SKIP LOCKED)
  UPDATE jobs SET … FROM c WHERE jobs.id = c.id` (Postgres has no `UPDATE … ORDER BY … LIMIT`).
- Processing is a SECOND transaction: lock order → offer → rider, do the work, and only then run the fenced
  completion on the job row (jobs are last in the lock order). Never hold a job-row lock while taking an
  order lock.
- Lease token is the fence; effects + fenced completion in one tx. `attempts` = failure budget;
  `reschedules` = normal waits. Live dedupe via partial unique `dedupe_key`; periodic via full unique
  `singleton_key` per time bucket.
- On start-up the worker immediately claims overdue jobs and expired leases (recovery after sleep/restart).

## 6. Money
`Decimal` only (`parse_float=Decimal`). qty int 1..100; ≤ 50 lines; unit_price > 0, ≤ 2 dp (reject, never
round); total = Σ qty × unit_price ≤ NUMERIC(12,2). Webhook amount must equal total exactly; no conversion.

## 7. AI support
- Genuine tool calling via an OpenAI-compatible client: Gemini free tier only (ADR-0013); no secondary provider.
- Tools read-only and server-bound (order id from the authenticated request, never from the model).
- Model output = `{intent, template_id, evidence_ids}` only; the server renders the whole answer.
- `source:"llm"` only after a real successful tool-calling round trip that validated; otherwise
  `source:"deterministic"` + `fallback_reason` (the ADR-0013 set: `llm_disabled`, `timeout`, `quota`, `rate_limited`,
  `budget_exhausted`, `provider_error`, `no_tool_call`, `invalid_model_output`, `internal_error`).

## 8. Zero-cost deployment
- One Azure for Students VM funded by student credit (ADR-0015): api and worker containers, PostgreSQL,
  Redis and Caddy under Docker Compose. No other paid services, no card, no billing upgrades.
- Heavy load tests run locally; cloud resources are for evaluation rehearsals only.

## 9. Conventions and commands
Python 3.12, FastAPI, SQLAlchemy 2 Core + asyncpg, Pydantic v2, Alembic, structlog. Tests use REAL Postgres and
Redis. Commands: `make up` · `make dev` · `make worker` · `make migrate` · `make test` · `make lint` · `make fmt`.
