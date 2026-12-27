# Tomato Live — Intelligent Delivery Orchestration Engine

**Correct by construction. Intelligent by design. Load-tested locally, with correctness verified under sustained workloads.**

Order dispatch and live tracking backend for India AI Open 2026 (Round 2, Software Engineer — Backend).

> Status: **Core backend implemented and deployed; local load testing completed.** Deployed commit: `3baf082`.

## Architecture in one paragraph
A FastAPI API plus a queue-driven dispatch worker. PostgreSQL 16 is the source of truth for every invariant
(order state machine, rider capacity, single assignment) and hosts the durable job queue. Redis 7 stores live
rider positions (GEO) for fast nearby-rider search; the last position is also stored in PostgreSQL, and nothing
correctness-critical depends on Redis. Live tracking is Server-Sent Events woken by PostgreSQL LISTEN/NOTIFY
(with a periodic poll as a safety net). Dispatch never runs inside an HTTP request.

## Deployment (zero additional cost)
Deployed on a single **Azure** virtual machine funded by **Azure for Students credit**; the VM is not free in
itself, it is paid from that credit. The project adds no other paid services, no card payments and no billing
upgrades (zero additional cost).

Live deployment: [Interactive API documentation](https://tomato-live-sakshi.indiasouthcentral.cloudapp.azure.com/docs) ·
[Health check](https://tomato-live-sakshi.indiasouthcentral.cloudapp.azure.com/health/live). The root URL has no
page (an API answers 404 there, in its standard error format).

The deployed commit is `3baf082`: the order lifecycle, queue-driven dispatch, SSE
tracking with live rider location and ETA, and AI support. The load-test tooling in `loadtest/` and the results below
are local only and are not part of the deployed service.

## Run locally
Requirements: Python 3.12, Docker (for PostgreSQL 16 and Redis 7), `make`.

```bash
cp .env.example .env   # local settings (development secrets only)
make up                # PostgreSQL + Redis in Docker, waits until healthy
make install           # .venv with the app and dev dependencies
make migrate           # alembic upgrade head
make dev               # API on http://localhost:8000 (docs at /docs)
make worker            # in a second terminal: dispatch, offer timeouts, presence sweep
```

Tests and lint (the same commands CI runs; the tests use real PostgreSQL and Redis and create their own
`tomato_test` database):

```bash
make test
make lint
```

AI support is optional: set `GEMINI_API_KEY` in `.env` to enable Gemini tool calling; without it,
`/api/support/ask` returns the deterministic answer with `fallback_reason: llm_disabled`.

## Evaluate the API
- **Interactive documentation:** `/docs` lists every endpoint and schema; health at `/health/live`.
- **Test actors:** `POST /api/eval/actors` creates synthetic restaurants, customers and riders near a point and
  returns a bearer token for each (it never creates admins). It is enabled only when the server runs with
  `EVAL_ENABLED=true`; otherwise it returns 404 by design. Example body:
  `{"restaurants": 1, "customers": 1, "riders": 2, "near": {"lat": 12.9716, "lng": 77.5946}}`.
  Use a token with **Authorize** in `/docs`.
- **Order lifecycle to try:** customer `POST /api/orders` (header `Idempotency-Key`) → signed
  `POST /api/payments/webhook` (`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`, body
  `{"id", "type": "payment.succeeded", "data": {"order_id", "amount"}}`) → restaurant
  `POST /api/orders/{id}/status` ACCEPTED, then READY → the worker offers the order to a nearby ONLINE rider
  (riders become ONLINE by sending `POST /api/riders/{id}/location`) → rider `GET /api/riders/{id}/offers` and
  `POST .../offers/{offerId}/accept` → PICKED_UP → DELIVERED. Follow it live with `GET /api/orders/{id}/track`
  (SSE): status events with replay by `Last-Event-ID`, plus, by default, `event: eta` frames whenever the
  estimate moves and, **for the order's customer and admins only**, `event: location` frames with the
  assigned rider's position (`order_id`, `lat`, `lng` to 4 decimals, `position_at`, `age_seconds`) while the
  order is READY or PICKED_UP. A position older than 60 s is never sent, and clients must not show a
  retained position as live once its `position_at` is more than 60 s old; restaurants and riders never
  receive rider coordinates. `?include=none` gives the events only. `GET /api/orders/{id}/eta` returns the
  same ETA.

## Test logins
There are no passwords: every request uses a bearer token (`Authorization: Bearer <token>`).
- **Customers, restaurants and riders:** create them with `POST /api/eval/actors` (enabled on the live
  deployment with `EVAL_ENABLED=true`):
  ```bash
  curl -s -X POST https://tomato-live-sakshi.indiasouthcentral.cloudapp.azure.com/api/eval/actors \
    -H 'Content-Type: application/json' \
    -d '{"restaurants": 1, "customers": 1, "riders": 2, "near": {"lat": 12.9716, "lng": 77.5946}}'
  ```
  The response gives an `id` and a `token` for each actor; paste a token into **Authorize** in `/docs`.
- **Admin:** no HTTP endpoint can create an admin, by design. Locally, `.venv/bin/python -m app.auth.cli admin`
  prints an admin token (for example for `GET /api/admin/audit`); the production admin token is not published.
- **Payment webhook:** no token; requests are signed with the webhook secret mandated by the brief
  (`PAYMENT_WEBHOOK_SECRET`, see `.env.example`).

## Feature status
| Feature | Status |
|---|---|
| Order lifecycle with an enforced state machine and per-role permissions | Done |
| Idempotent order creation (`Idempotency-Key`) | Done |
| Signed payment webhook (HMAC-SHA256, exact amount, duplicate events rejected) | Done |
| Queue-driven dispatch: nearest eligible rider, 30 s offers, accept/reject, timeout, re-dispatch | Done |
| Rider presence (offline after 60 s without a ping) and rider capacity | Done |
| Live tracking over SSE with replay by `Last-Event-ID` | Done |
| Live rider location on the tracking stream (order's customer and admins only) | Done (Milestone 5) |
| ETA: `GET /api/orders/{id}/eta` and `event: eta` frames | Done (no traffic data) |
| AI support: Gemini tool calling on real order data, deterministic fallback | Done |
| Admin invariant audit (`GET /api/admin/audit`) | Done |
| Evaluator test hook (`POST /api/eval/actors`) | Done |
| Delay classification (why an order is late) | Not implemented |
| Hiding `dispatch.current_offer.rider_id` from customers on `GET /api/orders/{id}` | Known gap, not fixed |
| 50,000 orders/day | Not demonstrated (local load test only, see below) |
| Deployment | Done: Azure VM, commit `3baf082` |

## AI support
`POST /api/support/ask` uses **genuine tool calling with Gemini** (`gemini-3.5-flash-lite`, free tier): the
model reads the real order through data tools and chooses from fixed answer templates (ADR-0013). Our own
budget caps calls at 14 per minute and 450 per day per process. Without a key, or on any model failure, the
deterministic answer (ADR-0012) is returned with a `fallback_reason`, so the core backend never depends on
the LLM being available. Gemini is the only provider implemented; there is no secondary provider.

## Load test results (local benchmark)

These are measurements on one development laptop. They are **not** proof of production capacity and **not** a 24-hour soak test. The scripts, safety checks and method are in [`loadtest/README.md`](loadtest/README.md). Each run's evidence (summary, metadata, every request's timing and status, 5-second resource samples, server logs) is in `docs/loadtest/<run_id>/`.

### Environment
- **Machine:** Intel Core i7-7600U laptop (4 logical CPUs), 3.8 GB RAM visible to Linux; Ubuntu on WSL, Windows host.
- **Services:** PostgreSQL 16 and Redis 7 in Docker on the same machine.
- **Application:** commit `9329845`, no application changes. 2 API processes (uvicorn, no reload), 2 job workers, default database pool (10 + 5 per process), worker concurrency 4.
- **Load generator:** one Python process on the **same machine**, sharing its CPU with the API, the workers, Postgres and Docker.
- **Database:** an isolated `tomato_load`, recreated for every run, seeded with 50,000 completed orders (one day of history) and audited clean before measuring.
- **Workload:** synthetic data only, through the real lifecycle:
  - open-loop Poisson order arrivals;
  - signed payment webhooks;
  - restaurant ACCEPTED, then READY;
  - **queue-driven dispatch by the workers**;
  - riders ping every 5 s, poll offers every 3 s, and accept 80% / reject 15% / ignore 5% (the 5% exercises the 30 s offer timeout);
  - pickup and delivery.
- **Other actors:**
  - 2% of customers cancel about 1 s after placing, while the order is still PLACED and **unpaid**; no payment webhook is sent for those orders;
  - 1% ask support (deterministic answers; no Gemini key used);
  - 10% follow the order over SSE with ETA; the rest poll the order and its ETA every 10 s.
- **Timing:** lifecycle timings are compressed (seconds instead of minutes), so placed-to-delivered is not a real delivery time.
- **Measurement:**
  - Latency is measured from each request's *scheduled* send time, so it includes queueing and avoids coordinated omission.
  - Percentiles cover every request scheduled in the measured window; warm-up and drain are excluded.
  - Dispatch times come from database timestamps.
- **Rates:**
  - 50,000 orders/day averages about 0.58 orders/s.
  - **The peak rate of 2.1 orders/s is a planning assumption:** 15% of 50,000 daily orders arriving in the busiest hour (7,500 / 3,600 s ≈ 2.08/s). It is not measured real-world traffic.

### Average load: 0.6 orders/s (run `20261226T100945Z-4f49aa`)
`.venv/bin/python -m loadtest.run --orders-per-sec 0.6 --duration 180 --fleet 80 --label avg-sanity-fleet80`

| Measure | Result |
|---|---|
| Offered / achieved (measured window) | 0.6 orders/s offered (Poisson); 107 orders scheduled in the window, all 107 placed (0.59/s) |
| All orders in the run (including warm-up) | 143: 142 delivered, 1 cancelled, 0 unfinished |
| Duration | 60 s warm-up + 180 s measured |
| Rider fleet | 80 riders, capacity 2 |
| Key endpoints, p95 | 96–259 ms |
| Key endpoints, p99 | 303–928 ms |
| Dispatch, READY → first offer | p50 0.35 s, p95 0.61 s, p99 0.80 s |
| Correctness | audits clean after seeding, mid-run and after the drain (0 violations in 8 checks); rider counters back to 0; 0 dead jobs; 0 unexpected errors or conflicts; nothing left assigned or pending |
| Resources (highest 5-second sample) | API 0.62 core (2 processes together), workers about 0.04 core each, 31 database connections, 0 lock waits, 0 deadlocks, at most 2 jobs due; job queue not growing |
| Load generator CPU (validity) | max 54% of a core, below the 85% limit: **valid** |

### Peak load: 2.1 orders/s (run `20261226T104302Z-2d59d9`)
`.venv/bin/python -m loadtest.run --orders-per-sec 2.1 --duration 600 --fleet 40 --label peak-fleet40`

| Measure | Result |
|---|---|
| Offered / achieved (measured window) | 2.1 orders/s offered (Poisson); 1,240 orders scheduled in the window, all 1,240 placed (2.07/s) |
| All orders in the run (including warm-up) | 1,371: 1,340 delivered, 31 cancelled, 0 unfinished |
| Duration | 60 s warm-up + 600 s measured |
| Rider fleet | 40 riders, capacity 2 |
| Key endpoints, p95 | 69–230 ms (slowest: order creation, 230 ms) |
| Key endpoints, p99 | 315–890 ms (slowest: rider pickup, 890 ms); the largest single request took 3.1 s |
| Dispatch, READY → first offer | p50 0.30 s, p95 0.59 s, p99 0.73 s |
| READY → rider assigned | p50 2.3 s; p95 32.4 s, which reflects the 5% of offers ignored on purpose waiting out the 30 s timeout |
| Correctness | audits clean after seeding, mid-run and after the drain (0 violations in 8 checks); 0 still-open assigned orders; 0 pending offers; rider counters back to 0; 0 dead jobs; 0 unexpected errors or conflicts; 0 workload task failures |
| Resources (highest 5-second sample) | API 0.68 core (2 processes together), workers about 0.07 core each, 31 database connections, 0 lock waits, 0 deadlocks, at most 5 jobs due; job queue not growing |
| Load generator CPU (validity) | max 67% of a core, below the 85% limit: **valid** |

"Key endpoints" means: order creation, payment webhook, the four order status changes, rider ping, and the order and ETA reads. Per-endpoint figures are in each run's `summary.md`.

### Runs that are not performance results
- **80-rider peak run (`20261226T101746Z-9a9cfc`): correctness evidence only.**
  - At 2.1 orders/s for 15 minutes with 80 riders, the audits were clean after seeding, mid-run and after the drain.
  - All 2,000 orders in the run (including warm-up) finished: 1,960 delivered, 40 cancelled. Nothing was stranded, and there were no unexpected errors.
  - **Its performance results are invalid.** The load generator reached 98% of a CPU core, so its request latencies may describe the generator falling behind rather than the server. They are not reported.
- **300-rider average run (`20261226T095642Z-3f2351`): invalid for performance.**
  - The generator reached 100% of a core at 0.6 orders/s; its correctness checks passed.
  - It showed that this generator can't drive 300 riders on this machine, which is why the valid runs use smaller fleets.

### Benchmark scope and limitations
The benchmarks focused on sustained average and assumed peak order-arrival rates on the available development machine.

- Higher-scale tests (4.2 orders/s and a 3,000-rider ping simulation) were outside the validated benchmark scope, because the single-process load generator became the limiting factor.
- No 24-hour soak test was conducted.
- The production VM was deliberately excluded, to avoid affecting the live competition deployment.

The server's maximum capacity has not been established. The reported results represent measured local performance under the documented workloads, not production capacity.

### What these results show, and what they don't
- **Throughput:** on this laptop, the system sustained 2.1 orders/s for 10 minutes.
- **Latency at that load:** p95 was below 250 ms on every key endpoint, and READY → first offer dispatch was below 1 second at p95.
- **Correctness:** all reported correctness audits and workload checks passed.
- **Maximum capacity:** in the higher-load experiments the load generator became the limiting factor, so **the server's maximum capacity has not been established**.
- **Not shown:**
  - production capacity (the Azure VM is a different machine);
  - behaviour over a full day;
  - real network latency (client and server share a machine);
  - real traffic patterns.

## AI assistance and usage log
This project was built with AI assistance (Claude) for design review, mentoring, and drafting code and tests.
The author reviewed, ran, tested, integrated and committed every change, and is responsible for every
engineering decision. Every test result and benchmark figure in this repository comes from real runs by the
author; none was produced or estimated by AI.

| Stage | How AI was used | What the author did |
|---|---|---|
| Design (Day 1) | drafted CLAUDE.md, the ADRs and the test plan from the brief; compared alternatives | chose the architecture and approved each ADR |
| Core backend (Day 2) | drafted code and tests for orders, payments, the job queue, presence and dispatch | reviewed, ran the tests against real PostgreSQL and Redis, set up CI, committed |
| Tracking, AI support, ETA (Day 3) | drafted Milestones 1, 4a/4b and 2, including the Gemini tool-calling safeguards | reviewed each patch over several revision rounds, ran the suites and live checks, deployed |
| Load test (Day 3) | drafted the isolated harness and the wording of the results | ran every load test, judged which runs were valid, approved the reported figures |
| Milestone 5 and docs (Day 4) | drafted rider location on the tracking stream, ARCHITECTURE.md and documentation fixes | required the privacy and staleness changes in review, applied the files, ran the full suite, deployed |
| Deployment | wrote the deploy, backup and rollback steps | ran every command on the Azure VM |
| Runtime | none besides `POST /api/support/ask`, which uses Gemini tool calling (see "AI support") | chose Gemini's free tier and the safeguards |
