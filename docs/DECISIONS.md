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

## ADR-0011 Live order tracking over SSE
`GET /api/orders/{id}/track` streams an order's events as Server-Sent Events. Postgres is the only source of
event data: the stream reads `order_events` by cursor (`seq > after`) and sends each event with `id: <seq>`, so a
client resumes with `Last-Event-ID` (no header = full history; a non-numeric id = 400 `INVALID_LAST_EVENT_ID`).
Wake-ups: `append_event` also runs `pg_notify('order_events', <order_id>)` in the same transaction, so Postgres
delivers it only if the transaction commits; it carries the order id and nothing else. Each API process keeps
ONE dedicated asyncpg LISTEN connection (not from the pool) and wakes the matching streams; if it drops, it
reconnects with backoff and wakes every stream to re-read. Redis is not used. ONE shared safety poll per process
runs every 5 s whether or not the listener works: a single batched query reads `orders.event_seq` for every
tracked order and wakes only streams whose cursor is behind, so a lost notification delays an update by at most
5 s and the poll costs one query per interval, not one per stream. Streams never poll on their own.
Races: a stream subscribes before its first read and clears its wake-up flag before every read. Status, newest
seq and the next events are read in one statement; `event: end` is sent only when the order is DELIVERED or
CANCELLED and every event up to `orders.event_seq` has been sent, so a reconnect to a finished order gets the
missing events (if any) and then `end` at once. The maximum duration is checked before every read, every event
and every wait, so a continuous backlog cannot keep a stream open past it.
Resources: no pooled connection is held while waiting; 15 s heartbeat comments; 500 streams per process
(503 `TOO_MANY_STREAMS` + Retry-After); 30 min maximum stream (the client reconnects with Last-Event-ID); sends
are backpressured and a client that does not read for 30 s is disconnected; SIGTERM/SIGINT end every stream at
once (uvicorn otherwise waits forever for open responses before shutting down).
Access: the same rule as `GET /api/orders/{id}` (404 if not a party), re-checked on every read; a caller who
stops being a party is disconnected (cannot happen today: `orders.rider_id` is only set once). Bearer header only, never a token in the
URL; the browser's native EventSource cannot set that header, so browser clients read the stream with fetch().
Privacy: admins get stored payloads unchanged; everyone else gets an allow-listed view (app/tracking/privacy.py)
that hides other riders' ids, distances and all free-text reasons; unknown event types get an empty payload.
Costs: NOTIFY serialises committing transactions that sent one (negligible at our volume); a hosted Postgres
must allow a direct (non-pooled) connection for LISTEN. Known limit: a stream is not cut when its JWT expires
(at most 30 min later the reconnect is refused). Deferred: rider live location (Milestone 1b).

## ADR-0012 Support answers: one bound order, evidence-traceable templates, explicit unavailability
`POST /api/support/ask {order_id, question}` answers about exactly ONE order. `order_id` is mandatory and binds
every tool: `bound_order()` opens one genuinely read-only `REPEATABLE READ` transaction, loads the order and
applies the same party rule as `GET /api/orders/{id}` (customer, its restaurant, assigned rider, admin; else 404)
inside it, and returns a `BoundOrder`. Tools accept only a `BoundOrder` (no order-id parameter), so they cannot
read another order and all facts come from one snapshot; durations use the transaction's `now()` (`db.now`).
Each fact is an evidence item `{id, value, display, source, derived_from}` marked public or admin-only.
Visibility follows ADR-0011: non-admins never get other riders' ids, offer distances or ids, `cancel_reason` or
rejection reasons (admin-only items are dropped before planning); the public per-offer view goes through
`app/tracking/privacy.py`. A planner (deterministic in 4a, Gemini in 4b per ADR-0006) chooses only an intent and
template ids; the server renders. Templates are fixed text WITHOUT digits plus slots bound to evidence, with a
precondition on the facts; rendering fails rather than state anything the facts contradict, and a failed plan
falls back to the deterministic one (then to `STATUS_GENERIC`). The response returns exactly the evidence the
answer rests on. ETA and delay causes are not available yet: they are never guessed, and `unavailable` lists,
per question, which of `eta` / `delay_cause` it asked for (no `eta` once an order is delivered or cancelled).
Intent rules are English keywords in a fixed priority ("why" alone decides nothing). The question is never
echoed, stored or logged. No new dependency, migration, environment variable or Redis use.

## ADR-0013 Gemini tool calling for support answers, with safeguards
With `GEMINI_API_KEY` set, `POST /api/support/ask` asks Gemini (`gemini-3.5-flash-lite`, OpenAI-compatible
API, `httpx` as a runtime dependency) to choose the answer; without it, or on ANY failure, the ADR-0012
deterministic answer is returned with `fallback_reason` (`llm_disabled`, `timeout`, `quota`, `rate_limited`,
`budget_exhausted`, `provider_error`, `no_tool_call`, `invalid_model_output`, `internal_error` for any
unexpected exception on the model path - logged by exception type only; cancellation is not caught). No Groq.
Protocol: the 4a snapshot runs first and its connection is released before any model call. Gemini gets the
question, a fixed instruction with the template catalogue, three data tools WITHOUT parameters (bound to the
order) and `choose_answer(intent, template_ids, evidence_ids)`. A data tool returns that tool's facts after
the ADR-0011/0012 privacy filter. Rejected: `choose_answer` before any data tool returned, mixed with data
calls or repeated; unknown tools; any data-tool arguments; malformed or extra fields; unknown intents or
templates; evidence the model was not given; a chosen template resting on evidence from a tool it did not
call; a failed precondition; more than 3 calls; wrong types (checked before any membership test);
`ETA_UNAVAILABLE` / `DELAY_CAUSE_UNAVAILABLE` (server-only: not in the model's catalogue, added only by the
question rules); `evidence_ids` not EXACTLY the evidence the chosen templates rest on (none missing, none
extra - the catalogue shows each template's evidence ids). The assistant message is sent back exactly as received
(all provider fields, e.g. thought signatures). The server adds the ETA / delay-cause unavailable sentences
the question asks for. `source: "llm"` only after a genuine round trip; `tools_called` then lists the data
tools the model requested (never `choose_answer`).
Safeguards, per process: every request is reserved before sending under an asyncio.Lock against 14 calls per
minute (60 s window, monotonic clock) and 450 per day (our application quota day from 08:00 UTC, wall clock;
not Google's own reset). A question starts only with 2 calls left; a refused reservation sends nothing.
These are our own limits: they reset on restart, are not shared between processes, and do not guarantee
staying within Google's quota. A 429 is never retried: deterministic answer plus a cooldown (60 s, doubling
per consecutive 429 up to 900 s, reset by a success) that does not assume a daily quota has recovered. One
8 s deadline (monotonic) covers the whole conversation; each request gets only the time left and the
in-flight request is cancelled at the deadline. Never logged: the question, tool results, request/response
bodies, the key. The free tier may use submitted content: synthetic competition data only.

## ADR-0014 Rider position in Postgres and explainable ETA estimates
Position: migration 0007 adds `riders.last_lat`, `last_lng`, `position_at` (NULLable; a CHECK makes the three
all-or-nothing and in range) and a partial index for preparation history. Backward-compatible: the previous
release runs unchanged on this schema (its own test suite passes on it), so a rollback needs no downgrade.
Roll back only with `up -d --no-deps api worker`: the previous image's `migrate` service would not know
revision 0007. The ping stays ONE statement: a CTE locks the rider row and reads `clock_timestamp()` ONCE from
the locked row; that one value sets `last_seen_at` and the whole `(last_lat, last_lng, position_at)`
observation, which is stored whole or not at all (kept whole if the clock ever stepped back). Pings to one
rider are serialised by the row lock, so a ping recorded earlier never overwrites one recorded later. The
order is the order in which the SERVER records pings: the frozen ping contract has no device timestamp, so a
ping delayed in transit cannot be told apart from a fresh one. Redis GEO is unchanged and still serves
dispatch only.
Model (`app/eta/model.py`, pure): haversine straight-line distance x `ETA_ROAD_FACTOR` (1.3, an assumption,
>= 1) at `ETA_RIDER_SPEED_KMH` (20); each leg shows straight-line and road distance; seconds are rounded UP.
No traffic data; no estimate is a guaranteed time. `kind`: `estimate` (assigned rider's latest position, at
most `ETA_POSITION_MAX_AGE_SECONDS` = 60 old), `earliest` (optimistic lower bound: no rider or no fresh
position, pickup assumed as soon as possible), `none` (with `reason`). ACCEPTED: ready = `accepted_at` + prep,
prep = median of the restaurant's newest 20 OTHER orders that reached READY with `ready_at >= accepted_at`
when there are >= 5, else `avg_prep_seconds`; overdue prep counts as zero and is flagged. READY: travel only.
PICKED_UP: rider to customer, or `none` without a fresh position. PLACED, DELIVERED, CANCELLED: `none`.
Missing or invalid coordinates (NaN, infinity, out of range) give no estimate for that leg, never an
exception or a guess. Settings are validated at startup.
API: `GET /api/orders/{id}/eta` (extra endpoint; same access rule as the order; computed per request from the
latest stored position). No coordinates for any role. SSE: only with `GET /track?include=eta` (opt-in:
existing clients and their exact frame sequence are unchanged), `event: eta` frames WITHOUT `id:`, never
stored in `order_events`: after the replay, after any read that delivered events, and at each heartbeat
tick; sent only on a structural change (status, kind, reason, prep basis/overdue, legs) or an arrival moved
by >= `ETA_SSE_MIN_CHANGE_SECONDS` (30) - a newer `position_at` alone sends nothing; never once the order has
finished; an ETA failure skips the frame, not the stream. Not in this ADR: delay classification, support tools.

## ADR-0015 Deployment on an Azure for Students VM (supersedes ADR-0009)
Oracle Cloud Always Free and Koyeb both required a payment card, which the zero-budget rule excludes. The
service runs on one Azure VM (Standard_B2als_v2, India South Central) funded by Azure for Students credit,
with Docker Compose running api, worker, PostgreSQL (named volume), Redis and Caddy (HTTPS); only ports
22/80/443 are open. Secrets live only in the server's `.env`. Redeploys pin a tested commit, take a database
backup before migrating, and leave the running version untouched if a migration fails. The deployment files
are generated on the server and are not in this repository. The ADR-0009 profiles (`split`/`single`), idle
quiet mode and Neon/Upstash budgets were not implemented, because a single always-on VM does not need them.

## ADR-0016 Rider location on the tracking stream; location and ETA frames on by default
The brief requires customers to see the rider move live with an ETA. The SSE stream (ADR-0011) now carries
`event: location` frames with the assigned rider's STORED position (`riders.last_lat/last_lng/position_at`,
ADR-0014): `{"type": "rider_location", "order_id", "lat", "lng", "position_at", "age_seconds"}`, coordinates
rounded to 4 decimals (about 11 m), no rider id (the customer needs where, not who), no `id:`, never stored in
`order_events` (replay and Last-Event-ID unchanged). Privacy (`privacy.rider_location_visible`): ONLY the
order's customer and admins, ONLY while a rider is assigned and the order is READY or PICKED_UP; restaurants
(even while READY), riders and anyone else never receive rider coordinates; nothing before assignment or after
DELIVERED/CANCELLED. Freshness: a position older than `ETA_POSITION_MAX_AGE_SECONDS` (60 s, the same limit as
the offline rule and the ETA) is never sent, and no frame announces that a position has gone stale.
Client contract: a client must NOT display a retained position as live once its `position_at` is more than
60 s old; the absence of newer frames never means the last one is still current. The ETA frames report the
staleness themselves (READY falls back to an `earliest` lower bound, PICKED_UP to no estimate, both with the
position's age). A frame is sent when the position is visible,
fresh and newer than the last one THIS stream sent, whatever woke the stream: an order that becomes eligible
(assignment, or becoming READY) gets the stored position at once, without waiting for a new ping. Pings send
no NOTIFY (one per rider every 5 s would flood the listener): the hub's ONE shared poll per process reads
`position_at` with `event_seq` (LEFT JOIN riders) and wakes only location streams that have not considered the
newest position, so a move reaches the customer within about one poll interval (5 s) at the cost of the same
single query; the stream reads the position in its existing one-statement snapshot with status, parties and
events. A newer position also makes the ETA due (still sent only on a material change). Location and ETA
frames are ON by default, because a client that only knows `GET /api/orders/{id}/track` should receive what
the brief asks for; `?include=none` restores the events-only stream, `?include=eta` / `?include=location`
select one. Not in this ADR: hiding `dispatch.current_offer.rider_id` from customers on GET /api/orders/{id}
(a known limitation, deliberately deferred).
