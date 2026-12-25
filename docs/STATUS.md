# STATUS — session handoff (update at the end of every session)

## Current phase
Day 1 and Day 2 complete. Day 3 in progress: tracking done (Milestone 1), AI support Milestone 4a done.
Deployed on Azure (see Deployment); local implementation continues milestone by milestone.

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
- Day 3 Milestone 0: two-worker recovery test made deterministic (Redis barrier instead of timing);
  258 tests passing locally in 5 consecutive full runs
- Day 3 feasibility (manual, outside the repo): genuine Gemini tool-calling round trip passed on the free
  tier (gemini-3.5-flash-lite, synthetic data only); measured 2–11 s per question, so a strict time budget
  and the deterministic fallback are required
- Day 3 Milestone 1: live order tracking — GET /api/orders/{id}/track (SSE) with Last-Event-ID replay from
  order_events; Postgres NOTIFY wake-ups plus one shared 5 s safety poll per process; role-filtered payloads;
  stream cap, heartbeat, 30 min limit, slow-client cut-off, clean SIGTERM (ADR-0011); 289 tests passing
  locally in 5 consecutive full runs
- Day 3 Milestone 4a: POST /api/support/ask — deterministic, database-grounded answers about one order
  (ADR-0012): one read-only REPEATABLE READ snapshot with the order-access check inside it; three
  order-bound tools; ADR-0011 privacy (no other riders' ids or free text for non-admins); templates with
  preconditions, every fact traceable to returned evidence; ETA and delay cause reported as unavailable,
  never guessed; 336 tests passing locally in 5 consecutive full runs

## Next
- Milestone 4b: Gemini tool calling (gemini-3.5-flash-lite, free tier) choosing templates; strict time
  budget; deterministic fallback; mocked-LLM tests and one manual live test
- Then: ETA estimate (with rider position), delay classification, Milestone 4c (ETA/delay support tools)
- Integration tests; load test (local, real measurements) before any throughput claim — 50,000
  orders/day NOT yet demonstrated; README and final submission check

## Open questions
ADR-0005 organiser questions; deployment target: must be free with no card (Oracle and Koyeb both need one).

## Deployment
- Azure for Students VM (Standard_B2als_v2, India South Central), Docker Compose: api, worker,
  postgres (named volume tomato-live_pgdata), redis, caddy (HTTPS). Only ports 22/80/443 are open.
- Live: https://tomato-live-sakshi.indiasouthcentral.cloudapp.azure.com/docs (deployed: a2301d2)
- Redeploy only after local tests and green CI, with the redeploy-only sequence (pins the tested commit;
  backup before migrate; migration failure leaves the running version untouched). Never edit the
  generated compose.yml/Dockerfile/Caddyfile on the server; secrets live only in the server's .env.
- Must stay up until 31 Jan 2027; credit forecast to be checked in Azure Cost Management.
