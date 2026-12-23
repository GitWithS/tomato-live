# Architecture decisions

Status of all entries: Accepted (2026-12-21/22) unless marked otherwise.

## ADR-0001 Stack and deployables
Python 3.12, FastAPI, SQLAlchemy Core + asyncpg, PostgreSQL 16, Redis 7, Alembic, SSE, Docker, pytest/Hypothesis.
One image; `api` + `worker` processes (or worker in-process, ADR-0009).
Why: `/docs` built in, explicit SQL for concurrency, Postgres constraints/SKIP LOCKED, Redis GEO.
Rejected: NestJS (more wiring), Go (learning overhead), Kafka/RabbitMQ (extra infra), WebSockets (one-way need).

## ADR-0002 Postgres job queue with fenced leases
Jobs table; enqueue in the same tx as the state change. Claim in its own short committed transaction (CTE: ORDER BY … LIMIT n FOR UPDATE SKIP LOCKED), then process
in a second transaction that locks order → offer → rider and updates the job row last; expired
leases are reclaimable and cost one attempt; lease token fences completion; effects + completion in one tx;
`attempts` vs `reschedules` separate; `dedupe_key` (live) and `singleton_key` (periodic, full unique).
Rejected: Redis Streams/Celery — enqueue would not be transactional; READY orders could lose their job.

## ADR-0003 Presence authority and candidate search
Postgres owns presence (row lock serialises ping vs sweeper). Redis holds positions only. Sweeps keep GEO
entries. GEOSEARCH paged 32→128→512→all; radius 3→5→8 km; eligibility re-checked in Postgres; conditional
reserve. No freshness window stricter than 60 s; per-order cooldown only. Batching off by default.

## ADR-0004 Clock, lock order, acceptance
Locks first, then `clock_timestamp()`. Global lock order orders→offers→one rider→jobs. Accept/timeout
predicates partition time; DB CHECK makes a late or timestamp-less acceptance unrepresentable.
`lock_timeout=2s`, `statement_timeout=5s`. Accept counts when decided under lock.

## ADR-0005 Contract assumptions (Proposed — pending organiser answers)
1 Payment does NOT auto-accept (flag `AUTO_ACCEPT_ON_PAYMENT`). 2 Order body: `restaurant_id`,
`items[{name,qty,unit_price}]`, `delivery{lat,lng}`, lenient aliases. 3 Amount equals total exactly.
4 Duplicate webhook → 409. 5 Eval riders seeded ONLINE near `near`. 6 `/offers` lists pending only.
7 SSE auth via header or `?token=`. 8 Submit by 26 Dec 18:00 IST.

## ADR-0006 Grounded AI by template selection
Model calls read-only tools, then returns `{intent, template_id, evidence_ids}`; server renders everything.
Providers: Gemini free tier (primary), Groq free tier (secondary) through one OpenAI-compatible client.
No Anthropic API at runtime (no credits). Daily request budget guard; quota exhaustion → honest
`deterministic` fallback. Free-tier prompts may be used by providers to improve products — only synthetic
order data is ever sent.

## ADR-0007 Money
Decimal parsing, strict precision and bounds, exact amount equality, no unit conversion.

## ADR-0008 Error taxonomy
Business conflicts (4xx) vs invariant violations (500). Audit reports only the latter plus data checks.

## ADR-0009 Zero-cost deployment
Preferred: Oracle Cloud Always Free Arm VM (1 OCPU / 6 GB) running api, worker, Postgres, Redis, Caddy
(HTTPS on an sslip.io hostname) via Docker Compose. Risks: card verification, region capacity, idle
reclamation (all of CPU, network, memory < 20 % over 7 days), terms changes.
Fallback: Koyeb Free (single profile, worker in-process) + Neon Free + Upstash Free; cold starts accepted,
no keep-awake pings. Required: idle quiet mode (Neon 100 CU-hours/month), Redis command budget (500K/month),
pending-job recovery on start-up. No paid services or billing, ever.

## ADR-0010 Rider offer actions and the reject endpoint
The contract fixes `GET /api/riders/:id/offers` and `POST .../accept`; we add `POST .../reject` (adding a path
keeps the contract). Accept and reject both lock order → offer → one rider and read the clock after the locks:
they succeed only if the offer is PENDING and t < expires_at, otherwise 409 `OFFER_EXPIRED`. Repeating the same
decision returns 200 (safe retries); the opposite decision returns 409 `OFFER_NOT_PENDING`. Reject frees the
reserved slot and only enqueues a dispatch job (dispatch never runs in HTTP); the 120 s per-order cooldown stops
the same rider being asked again at once. Capacity: offer +1 reserved; accept moves it to active_load;
reject/expiry/cancel-while-offered release reserved; delivered or cancelled-after-assignment release active_load.
Deferred: cancelling an offline rider's open offer early; until then it simply expires within 30 s.
