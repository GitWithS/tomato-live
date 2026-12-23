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


## Next (23 Dec)
- Deploy skeleton (Oracle Always Free or fallback); live LLM tool-calling check
- Job queue (fenced leases), presence + positions, dispatch, accept/timeout, audit, race tests

## Open questions
ADR-0005 organiser questions; deployment target (Oracle card availability).


## ADR-0010 Rider offer actions and the reject endpoint
The contract fixes `GET /api/riders/:id/offers` and `POST .../accept`; we add `POST .../reject` (adding a path
keeps the contract). Accept and reject both lock order → offer → one rider and read the clock after the locks:
they succeed only if the offer is PENDING and t < expires_at, otherwise 409 `OFFER_EXPIRED`. Repeating the same
decision returns 200 (safe retries); the opposite decision returns 409 `OFFER_NOT_PENDING`. Reject frees the
reserved slot and only enqueues a dispatch job (dispatch never runs in HTTP); the 120 s per-order cooldown stops
the same rider being asked again at once. Capacity: offer +1 reserved; accept moves it to active_load;
reject/expiry/cancel-while-offered release reserved; delivered or cancelled-after-assignment release active_load.
Deferred: cancelling an offline rider's open offer early; until then it simply expires within 30 s.
