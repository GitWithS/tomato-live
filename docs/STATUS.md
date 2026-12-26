# STATUS — session handoff (update at the end of every session)

## Current phase
Day 1 and Day 2 complete. Day 3: tracking (Milestone 1), AI support (4a, 4b) and rider position + ETA
(Milestone 2) done and deployed; local load test done; README updated.
Day 4: Milestone 5 (rider location on the tracking stream) done and deployed (3baf082, see Deployment).
Remaining: final submission check (deadline moved to 27 Dec, end of day).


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
- Day 3 Milestone 4b: Gemini tool calling for POST /api/support/ask (ADR-0013) — gemini-3.5-flash-lite via
  the OpenAI-compatible endpoint calls the order-bound tools and chooses server-written templates; the
  server validates every choice (strict tool protocol, preconditions, exact evidence declaration) and
  renders the answer itself; ETA and delay-cause statements are added by the server only; any failure
  falls back to the 4a answer with a reason. Process-local budget 14/min and 450/day (day from 08:00 UTC),
  reserved before sending; 429 cooldown 60 s doubling to 900 s, no retry; one 8 s deadline; logs carry
  outcomes only. Off unless GEMINI_API_KEY is set. 414 tests passing locally in 5 consecutive full runs.
  Live check (synthetic data): locally 4 of 5 questions answered by Gemini, the fifth fell back safely;
  in production `source: llm` with the correct answer
- Day 3 Milestone 2: rider position in Postgres and explainable ETA (ADR-0014). Migration 0007 adds
  riders.last_lat/last_lng/position_at (all-or-nothing CHECK), backward-compatible. The ping stays one
  statement: row lock, time read once, position stored only if strictly newer than last_seen_at (same rule
  as Redis); Redis gets what Postgres holds, versioned by position_at. GET /api/orders/{id}/eta: haversine x
  road factor 1.3 at 20 km/h, prep from the restaurant's history (>= 5 of the newest 20 other orders) or its
  default; kinds estimate / earliest / none; no traffic, no coordinates in output. Opt-in SSE `event: eta`
  frames with ?include=eta (no id, not stored). At the Milestone 2 verification point, 513 tests passed
  locally in five consecutive full-suite runs; live check passed (none -> earliest -> estimate, a far ping
  raised the estimate, eta frame on the stream). Deployed 26 Dec; database migrated to `0007_rider_position`;
  backup created before migration: `tomato-20261226-065938.sql.gz`
- Day 4 Milestone 5: rider location on the tracking stream (ADR-0016). `event: location` frames with the
  assigned rider's stored position (order_id, lat/lng to 4 decimals, position_at, age_seconds; no rider id),
  no SSE id, never stored. Only the order's customer and admins, only while READY or PICKED_UP; restaurants
  and riders never. A position older than 60 s is never sent as live (the ETA reports the staleness). The
  stored position is sent as soon as the order becomes eligible, without waiting for a ping. Woken by the
  hub's one shared poll (pings send no NOTIFY). Location and ETA frames on by default, `?include=none` for
  events only. /docs tagline matches the README; version 0.9.0 (pre-stable). 531 tests passing locally in three
  consecutive full-suite runs (18 new; each of nine deliberate breaks caught). Deployed 27 Dec (3baf082, no migration)
- Day 3 local load test (`loadtest/`, results in README and `docs/loadtest/<run_id>/`): isolated database
  `tomato_load` and Redis db 2, its own API on port 8100, 50,000 seeded orders, open-loop arrivals through the
  real lifecycle with queue-driven dispatch; correctness, performance and validity judged separately.
  Valid runs: 0.6 orders/s (80 riders, 3 min) and 2.1 orders/s (40 riders, 10 min): at 2.1 orders/s p95
  69-230 ms on the key endpoints, READY -> first offer p95 0.59 s, all audits clean, generator max 67%.
  Two runs (300 and 80 riders) invalid for performance: the load generator saturated; correctness passed

## Next
- Final submission check (git status, lint, tests, CI, production health). No new features before it
- Review and resolve the known dispatch `rider_id` privacy gap before any further release (a known
  limitation requiring review, not a confirmed exploitable vulnerability; see Known limitations)
- After submission: reboot the VM for the pending security update (planned, not urgent); set an Azure cost
  alert and check the credit forecast; delay classification and Milestone 4c only after that, if time allows

## Known limitations
- Support (4b): an off-topic question may fall back to the 4a answer (seen once live: the model declared
  evidence it was not given; the choice was rejected and the correct out-of-scope reply was given)
- Support (4b): the call budget is per process and restarts at zero when the app restarts; Google's own
  free-tier limits remain the outer bound
- Privacy: GET /api/orders/{id} shows `dispatch.current_offer.rider_id` to customers (flagged, not fixed;
  deliberately left out of the Milestone 5 release to keep its scope to rider location)
- ETA (Milestone 2): no traffic data; "newer" ping = order the server records pings (the contract has no
  device timestamp); after a rollback to 4b, roll back only with `up -d --no-deps api worker`
- Live tracking: rider positions reach a stream within about one shared-poll interval (5 s) plus the ping
  interval; no per-ping push by design (ADR-0016)
- Load test: one laptop, short runs; the single-process load generator saturated above 40 riders at 2.1
  orders/s, so 2x peak and the 3,000-rider ping test were not run and the server's maximum capacity is not
  established. Not a 24 h soak and not the production VM. 50,000 orders/day is NOT claimed as demonstrated

## Open questions
ADR-0005 organiser questions. (Deployment target resolved: Azure for Students VM, see Deployment.)

## Deployment
- Azure for Students VM (Standard_B2als_v2, India South Central), Docker Compose: api, worker,
  postgres (named volume tomato-live_pgdata), redis, caddy (HTTPS). Only ports 22/80/443 are open.
- Live: https://tomato-live-sakshi.indiasouthcentral.cloudapp.azure.com/docs (deployed: 3baf082, Milestone 5;
  includes Milestone 2 and 4b). Verified 27 Dec: commit 3baf082 on the server, api healthy, /health/live ok,
  version 0.9.0 in the production OpenAPI, no errors in the api/worker logs; a live check of location frames
  on production was not run (covered by the local tests). Verified 26 Dec (9329845): alembic
  0007_rider_position, ETA endpoint 401 without a token, POST /api/support/ask in the production OpenAPI
- GEMINI_API_KEY lives only in the server's .env (mode 600), entered with `read -s`; latest backup
  `tomato-20261226-182642.sql.gz` (UTC, before the Milestone 5 deploy). Rollback image:
  `tomato-live-app:previous` (351300c07b33, commit 9329845), tagged before the Milestone 5 build
- The VM reports "System restart required" (pending security update): reboot after submission, then check
  that all containers are back
- Redeploy only after local tests and green CI, with the redeploy-only sequence (pins the tested commit;
  backup before migrate; migration failure leaves the running version untouched). Never edit the
  generated compose.yml/Dockerfile/Caddyfile on the server; secrets live only in the server's .env.
- Must stay up until 31 Jan 2027; credit forecast to be checked in Azure Cost Management.
