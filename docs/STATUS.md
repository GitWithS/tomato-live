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

## Next (23 Dec)
- Deploy skeleton (Oracle Always Free or fallback); live LLM tool-calling check
- Job queue (fenced leases), presence + positions, dispatch, accept/timeout, audit, race tests

## Open questions
ADR-0005 organiser questions; deployment target (Oracle card availability).
