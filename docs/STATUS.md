# STATUS — session handoff (update at the end of every session)

## Current phase
Day 1 (22 Dec) complete: foundation, auth, orders, payments.

## Done
- Repo, docs (CLAUDE.md, DECISIONS.md), Python project, Docker Compose (Postgres 16, Redis 7)
- FastAPI core: settings, error format, request ids, /health, /health/live, /docs
- Alembic migrations 0001–0004, GitHub Actions CI
- JWT auth (4 roles), /api/auth/me, admin token CLI, POST /api/eval/actors
- Orders: idempotent creation, money rules, state machine, event log
- Payment webhook: raw-body HMAC, freshness, replay protection, amount rules
- Durable Postgres job queue (migration 0005_jobs) and worker (`make worker`): SKIP LOCKED claims,
  lease-token fencing, crash recovery on restart, retries with backoff, dead jobs after 5 attempts
- Rider presence: POST /api/riders/:id/location (Postgres ONLINE + last_seen_at, Redis GEO via an
  out-of-order-safe Lua script); presence_sweep every 10 s marks riders OFFLINE after 60 s; worker entry
  point moved to `python -m app.jobs` (fixes handlers missing when run as a script)
- Automatic dispatch (migration 0006_dispatch): READY enqueues a dispatch job in the same transaction;
  the worker offers the order to the nearest eligible rider (Redis GEO candidates 3/5/8 km, eligibility
  re-checked under the rider row lock), reserves one capacity slot, 30 s offer with a fenced timeout job
  that expires it, releases the slot and re-dispatches; 120 s per-order cooldown; DB constraints forbid
  two open/accepted offers per order and any late acceptance
- Rider offer actions: GET /api/riders/:id/offers (open offers with pickup/drop-off), accept (assigns the
  order: offer ACCEPTED, reserved -> active_load, orders.rider_id, RIDER_ASSIGNED), reject (extra endpoint,
  ADR-0010); capacity released on DELIVERED and CANCELLED; derived `dispatch` object on order JSON
- Data audit (`app/audit`, GET /api/admin/audit, admin only): 8 checks on one REPEATABLE READ snapshot —
  rider counters, capacity, assignment = accepted offer, one acceptance, no late acceptance, every open
  offer has a timeout job, no stuck READY order, gap-free event log
- Crash/recovery tests with real worker processes (tests/test_recovery.py): kill -9 mid-job → a new worker
  finishes it exactly once after the 5 s lease; crash with an open offer → the offer still expires and moves
  to the next rider; two workers share 8 orders with accepts/rejects/deliveries/cancels → audit clean


## Next
- Load test (local only, real measurements) before any throughput claim; 50,000 orders/day NOT yet demonstrated
- 24 Dec: deploy skeleton (Oracle Always Free or fallback); live LLM tool-calling check; SSE tracking

## Open questions
ADR-0005 organiser questions; deployment target (Oracle card availability).


