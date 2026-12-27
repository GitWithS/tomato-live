# Architecture

Tomato Live is an order dispatch and live tracking backend: one FastAPI API, one queue-driven dispatch
worker, PostgreSQL 16 as the source of truth and Redis 7 for nearby-rider search. This document describes how
the parts fit together; the reasons behind each choice are recorded as ADRs in
[docs/DECISIONS.md](docs/DECISIONS.md), and how to run and evaluate the API is in the [README](README.md).

## Components

```
                         HTTPS
  customers, restaurants,  │
  riders, admins           ▼
                      ┌─────────┐
                      │  Caddy  │  TLS, reverse proxy (deployment only)
                      └────┬────┘
                           ▼
  ┌──────────────────────────────────────────┐        ┌──────────────────────┐
  │ api  (FastAPI, uvicorn)                  │  GEO   │ Redis 7              │
  │  orders · payments webhook · riders      │◄──────►│  rider positions     │
  │  offers · tracking (SSE) · ETA · support │  ping  │  (GEO set) for       │
  │  eval actors · admin audit · health      │        │  nearby-rider search │
  └───────┬───────────────────▲──────────────┘        └──────────▲───────────┘
          │ SQL (one tx per   │ LISTEN order_events               │ GEOSEARCH
          │ state change,     │ + one shared 5 s poll             │
          │ jobs enqueued in  │                                   │
          │ the same tx)      │                                   │
          ▼                   │                                   │
  ┌───────────────────────────┴──────────────┐        ┌───────────┴──────────┐
  │ PostgreSQL 16 (source of truth)          │ claim  │ worker               │
  │  orders, order_events (append-only),     │◄──────►│  (python -m app.jobs)│
  │  offers, riders (presence, capacity,     │ SKIP   │  dispatch_order      │
  │  last position), jobs (durable queue),   │ LOCKED │  offer_timeout       │
  │  idempotency keys, payments              │        │  presence_sweep      │
  └──────────────────────────────────────────┘        └──────────────────────┘
                                                       Gemini API (optional, support answers only)
```

- **api** serves every HTTP endpoint. It never dispatches: a state change that needs dispatch enqueues a job
  in the same transaction.
- **worker** claims jobs from the PostgreSQL queue and runs dispatch, offer timeouts and the presence sweep.
- **PostgreSQL** holds every invariant (state machine, rider capacity, single assignment) as rows, locks and
  constraints, plus the durable job queue and the event log.
- **Redis** holds rider positions only, for fast candidate search. Nothing correctness-critical depends on it:
  every candidate is re-checked in PostgreSQL before it is offered an order (ADR-0003).
- **Gemini** is optional and used only by `POST /api/support/ask`; without it the answer is deterministic.

Code layout: `app/orders`, `app/payments`, `app/riders`, `app/dispatch`, `app/jobs` (queue and worker),
`app/tracking` (SSE), `app/eta`, `app/support`, `app/eval`, `app/audit`, `app/auth`, `app/core` (config,
database, errors, events, logging).

## Order lifecycle

```
PLACED ──(restaurant)──► ACCEPTED ──(restaurant)──► READY ──(rider)──► PICKED_UP ──(rider)──► DELIVERED
   │                        │                         │
   └─► CANCELLED            └─► CANCELLED             └─► CANCELLED (admin only)
  (customer, restaurant)    (restaurant)
```

- The transitions and who may perform each are one table in `app/orders/state_machine.py` (pure functions,
  unit-tested); anything not listed is rejected. Admins may perform every listed transition.
- `POST /api/orders` requires an `Idempotency-Key`: a retry with the same key and body returns the original
  response, a different body with the same key is rejected.
- Payment arrives by a signed webhook (`X-Signature`, HMAC-SHA256 over `<t>.<raw body>`, 300 s tolerance).
  The amount must equal the order total exactly (Decimal, ADR-0007); a duplicate event returns 409. Payment does
  not accept the order automatically (`AUTO_ACCEPT_ON_PAYMENT`, off by default; ADR-0005).
- Every change to an order (status, payment, offers, assignment) appends a row to `order_events` with a
  per-order sequence number, in the same transaction as the change; rider location pings are not order
  events. This append-only log is what tracking replays.

## Dispatch (queue-driven, never inside an HTTP request)

1. When an order becomes READY, the same transaction enqueues a `dispatch_order` job (ADR-0002).
2. A worker claims it in a short transaction (`FOR UPDATE SKIP LOCKED`). Jobs are leased and fenced by a lease
   token: an expired lease can be reclaimed by another worker, and the fencing stops a stale worker from
   committing effects after its lease has been superseded (at-least-once execution, effects at most once).
3. Candidate search: Redis `GEOSEARCH` around the restaurant, widening 3 → 5 → 8 km and paging 32 → 128 → 512
   → all. Each candidate is re-checked in PostgreSQL (ONLINE, seen within 60 s, free capacity, not asked about
   this order in the last 120 s) and a slot is reserved conditionally.
4. An offer is created with a 30 s expiry, and an `offer_timeout` job is enqueued for that moment.
   No eligible rider: the job is rescheduled (5 s, growing to at most 15 s).
5. The rider polls `GET /api/riders/{id}/offers` and accepts or rejects. Accept, reject and timeout all lock
   order → offer → rider in one global order and read the clock after the locks, so exactly one of them wins
   (ADR-0004, ADR-0010). Reject or expiry frees the reserved slot and enqueues dispatch again.
6. Accept sets `orders.rider_id` once and moves the slot from reserved to active; delivery or cancellation
   releases it.

Rider presence: each `POST /api/riders/{id}/location` marks the rider ONLINE and records the position and its
time in PostgreSQL (`riders.last_lat/last_lng/position_at`) first; what PostgreSQL then holds is copied to
Redis GEO for nearby-rider search. PostgreSQL is authoritative for ETA and tracking; Redis only finds
candidates, which are re-checked in PostgreSQL (ADR-0003, ADR-0014). The periodic `presence_sweep` marks
riders OFFLINE after 60 s without a ping.

## Live tracking (SSE)

`GET /api/orders/{id}/track` streams the order's events as Server-Sent Events (ADR-0011, ADR-0016).

- **Replay:** events are read from `order_events` by sequence number and sent with `id: <seq>`, so a client
  resumes with `Last-Event-ID`. `event: end` is sent once the order is DELIVERED or CANCELLED and every event
  has been sent.
- **Wake-ups:** `append_event` also sends `pg_notify` in the same transaction, so a notification exists only
  if the change committed. Each API process holds one LISTEN connection, plus ONE shared safety poll every 5 s
  that reads all tracked orders in a single query, so a lost notification delays an update by at most 5 s.
- **Frames besides events (on by default):** `event: eta` when the estimate moves materially, and
  `event: location` with the assigned rider's stored position (`lat`/`lng` to 4 decimals, `position_at`,
  `age_seconds`, no rider id). Location goes **only to the order's customer and admins, only while READY or
  PICKED_UP**; a position older than 60 s is never sent. Clients must stop showing a retained position as live
  once its `position_at` is more than 60 s old: the absence of a newer frame does not mean the last one is
  current. `?include=none` gives events only; `?include=eta` or `?include=location` selects one.
- **Access and privacy:** the same party rule as `GET /api/orders/{id}`, re-checked on every read; non-admins
  get an allow-listed view of each event (`app/tracking/privacy.py`).
- **Limits:** 500 streams per process, 30 min per stream (reconnect with `Last-Event-ID`), 15 s heartbeats,
  slow clients cut after 30 s; no pooled database connection is held while a stream waits.

## ETA

`GET /api/orders/{id}/eta` and the `eta` frames use one pure model (`app/eta/model.py`, ADR-0014):
straight-line distance × a road factor (1.3) at 20 km/h, plus preparation time from the restaurant's recent
orders (median of the newest 20 that reached READY, when there are at least 5). Each estimate says what kind it
is (`estimate`, `earliest` lower bound, or `none` with a reason) and shows its legs. No traffic data is used,
and no estimate is a guaranteed time.

## AI support

`POST /api/support/ask {order_id, question}` answers about exactly one order (ADR-0012, ADR-0013):

- The order is loaded in one read-only snapshot with the same access rule as the order endpoint; facts become
  evidence items, privacy-filtered by role.
- With `GEMINI_API_KEY` set, Gemini uses **genuine tool calling**: it calls data tools bound to that order,
  then `choose_answer(intent, template_ids, evidence_ids)`. The server validates every choice and renders the
  answer from fixed templates, so the model chooses but never writes the facts.
- Without a key, or on any failure (timeout, quota, invalid output and others), the deterministic answer is
  returned with a `fallback_reason`. Our own call budget (14 per minute, 450 per day per process) and an 8 s
  deadline protect the free tier. The core backend never depends on the model being available.

## Correctness and operations

- **Errors:** business conflicts are 4xx with stable codes; invariant violations are 500 (ADR-0008).
- **Audit:** `GET /api/admin/audit` (admin only) checks the stored data against the invariants.
- **Tests:** pytest against real PostgreSQL and Redis (`make test`), the same in CI; Ruff for lint and format.
- **Load test:** an isolated local harness in `loadtest/`; results and their limits are in the README. Capacity
  for 50,000 orders/day is not claimed as demonstrated.
- **Evaluator hook:** `POST /api/eval/actors` creates synthetic restaurants, customers and riders with tokens,
  only when `EVAL_ENABLED=true`.

## Deployment

One Azure for Students VM (ADR-0015) runs Docker Compose with `api`, `worker`, PostgreSQL (named volume),
Redis and Caddy (HTTPS); only ports 22, 80 and 443 are open, and secrets live only in the server's `.env`.
Redeploys pin a tested commit, back up the database first and keep the previous image for rollback. The
deployment files are generated on the server and are not in this repository.

## Known limitations

See "Known limitations" in [docs/STATUS.md](docs/STATUS.md). The main ones: delay classification is not
implemented; `dispatch.current_offer.rider_id` is visible to customers on `GET /api/orders/{id}`; ETAs use no
traffic data; the load test ran on one laptop, so the server's maximum capacity is not established.
