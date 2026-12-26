# Load test

Measures what **this machine** sustains — throughput, latency, dispatch time, resource use — and whether
**correctness** holds under load. It does not prove production capacity (see "What a run does not show").

## Safety (enforced by the script, not by convention)
- Talks only to `127.0.0.1`; uses only the database **`tomato_load`** and Redis database **2**. It refuses to
  run otherwise, and refuses when `APP_ENV=production` is set in the shell.
- Each run **drops and recreates `tomato_load`** and flushes Redis db 2. It never touches `tomato` (your dev
  data), `tomato_test` or production.
- Starts its **own** API (port 8100, no `--reload`) and workers with that configuration, and stops them at the
  end. Your `make dev` server on port 8000 is not affected. No Gemini key is passed: support answers stay
  deterministic and no free quota is used.
- Refuses to start if port 8100 is already in use, and after start-up checks that the process listening on
  the port **is the API this run started** (by PID), so it can never measure or audit another service.
- Every child process (API with its worker processes, both job workers, the Scenario B ping process) runs in
  its own process group and is stopped in a `finally` block, with every background task cancelled — also
  when a run fails or is interrupted with Ctrl+C. It warns if anything still listens on the port afterwards.
- Needs only what the project already has (`httpx`, `asyncpg`, `redis`). Docker figures are read with
  `docker stats`; without Docker they are simply absent.

## Before a run
```bash
docker compose up -d
until docker compose exec -T postgres pg_isready -U tomato >/dev/null 2>&1; do sleep 1; done
```
Stop `make dev` / `make worker` if they are running (not required, but they would compete for the CPU).

## Runs performed (26 Dec 2026, commit `9329845`)
Results and their interpretation are in the main [README](../README.md#load-test-results-local-benchmark).

| Run ID | Command options (after `.venv/bin/python -m loadtest.run`) | Validity | Correctness | Reported as |
|---|---|---|---|---|
| `20261226T095642Z-3f2351` | `--orders-per-sec 0.6 --duration 180 --label avg-sanity` (default fleet 300) | **invalid**: generator 100% of a core | PASS | not a performance result |
| `20261226T100945Z-4f49aa` | `--orders-per-sec 0.6 --duration 180 --fleet 80 --label avg-sanity-fleet80` | **valid**: generator max 54% | PASS | **average-load result** |
| `20261226T101746Z-9a9cfc` | `--orders-per-sec 2.1 --duration 900 --fleet 80 --label peak` | **invalid**: generator 98% of a core | PASS | correctness evidence only |
| `20261226T104302Z-2d59d9` | `--orders-per-sec 2.1 --duration 600 --fleet 40 --label peak-fleet40` | **valid**: generator max 67% | PASS | **peak-load result** |

`--label` only names the run in its report; it does not change the workload. Each run first seeds 50,000
completed orders (about 1–2 minutes) and must pass the audit before anything is measured.

0.58 orders/s = 50,000 orders/day on average. 2.1 orders/s is a planning assumption: the busiest hour
carries 15% of the day's orders. It is not measured traffic.

**Planned but not run.** These are not results:
- 2× peak (4.2 orders/s) and 3× peak (6.3 orders/s).
- Peak with a 3,000-rider ping-only fleet (Scenario B, `--ping-riders 3000`), and the reduced 500-rider
  version considered later.

Reason: in the higher-load experiments, this single-process generator on a 4-logical-CPU laptop became the
limiting factor (the two invalid runs above). At these sizes those runs would have been invalid too.
Running them properly needs the generator split across processes or machines.

**Generator capacity on this machine (observed):** 300 riders saturated it even at 0.6 orders/s; 80 riders
were valid at 0.6 orders/s but saturated at 2.1 orders/s; 40 riders were valid at 2.1 orders/s. The
validity check (generator below 85% of a core) is what caught both invalid runs.

## What one run does
1. Recreates and migrates `tomato_load`; starts 2 API processes and 2 worker processes.
2. Creates actors through the eval hook: 200 restaurants, 5,000 customers, 300 riders (Scenario A, capacity
   2) around Bengaluru, and optionally the ping-only fleet around Delhi (Scenario B).
3. Seeds one day of completed history (consistent with every schema and audit rule); runs the audit — if it
   is not clean, the run stops: the seed must be fixed before anything is measured.
4. **Scenario A** — Poisson order arrivals at the offered rate, each through the real lifecycle: create →
   signed payment webhook → restaurant ACCEPTED (1–3 s) → READY (5–20 s) → the **worker** dispatches →
   riders poll offers every 3 s and accept 80% / reject 15% / ignore 5% (the real 30 s timeout) → PICKED_UP
   (2–5 s) → DELIVERED (5–15 s). 2% of customers cancel while the order is still PLACED, before the
   payment webhook is sent (those orders end CANCELLED and unpaid); 1% ask support; 10% follow the order
   over SSE with `?include=eta`, the others poll the order and its ETA every 10 s. Riders ping every 5 s.
5. **Scenario B** (`--ping-riders N`) — a separate process; N riders ping every 5 s (3,000 → ~600/s). They
   are far from every Scenario A restaurant, so they never get offers, and they do **not** poll offers:
   Scenario B measures location updates only. It runs through warm-up and the measured window; its
   latency, rate and CPU are reported for the measured window only.
6. After the measured window, arrivals stop and in-flight orders **and delivery tasks** drain (up to
   180 s; unfinished ones are counted); only then does the final audit run (it also runs once mid-run, in
   its own task, with its time recorded).

Error classification: only `409 OFFER_EXPIRED` on offer accept/reject (the 30 s timeout won the race) is an
expected business outcome. Any other 409 — e.g. `OFFER_NOT_PENDING`, which this workload never
legitimately causes — is **unexpected**, so a concurrency bug can't hide in the expected count.

## How it measures
- Latency is measured from each request's **scheduled** time (no coordinated omission); percentiles are
  computed from all requests in the measured window (warm-up and drain excluded).
- Dispatch time comes from the database's own timestamps (READY → first offer → assigned).
- Every 5 s: CPU and memory of the API and worker processes, Postgres and Redis containers, Postgres
  connections, commits, deadlocks, lock waits, the backlog of **due** jobs, and the generator's own CPU.

## How a run is judged (declared before running)
- **Correctness** — audits clean before, during and after; no dead jobs; every order finished; rider
  counters back to 0; no READY order left without an offer; no delivery still running when the drain
  ends; **no unexpected 409** (any 409 other than `OFFER_EXPIRED`); no unexpected 4xx (that would make the run
  invalid). A correctness failure is never reported as a successful run.
- **Performance** — unexpected errors < 0.1%; p95 < 300 ms and p99 < 1 s on the key endpoints; dispatch
  READY → first offer p95 < 2 s; job backlog not growing; ≥ 99% of scheduled orders accepted.
- **Validity** — the generator (either process) stays below 85% of a CPU core; otherwise the numbers may
  describe the generator, not the server.

## Output: `docs/loadtest/<run_id>/`
| File | Contents |
|---|---|
| `summary.md` | the verdicts and all tables (start here) |
| `summary.json` | the same, machine-readable, including audit results |
| `meta.json` | commit, changed application files (if any), machine, Docker, configuration, targets |
| `requests.csv.gz` | every request, 7 columns: `label`, `scheduled_epoch` (used for the measured-window filter), `scheduled_mono`, `started_mono`, `finished_mono` (latency = `finished_mono − scheduled_mono`), `status`, `code` (the API error code, if any). No URLs, IDs, tokens or headers |
| `resources.csv` | the 5-second resource and queue samples |
| `api.log`, `worker*.log` | the server processes' logs |

## What a run does not show
- Production capacity (the Azure VM is a different machine and was not load-tested).
- Real traffic shape (the busiest-hour share is an assumption).
- Network latency (everything runs on one machine).
- A full day of operation (each tier lasts minutes, not 24 hours).
