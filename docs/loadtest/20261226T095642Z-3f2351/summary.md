# Load test 20261226T095642Z-3f2351 — avg-sanity

- Commit `9329845` · started 2026-12-26 09:56:42 UTC
- Machine: Intel(R) Core(TM) i7-7600U CPU @ 2.80GHz, 4 logical CPUs, 3858 MB RAM; Docker: 4 CPUs, 4045983744 bytes
- Processes: 2 API (uvicorn, no reload), 2 workers; DB pool app default (10 + 5 overflow) per process
- Workload: 0.6 orders/s offered (Poisson), 60 s warm-up + 180 s measured; fleet 300 riders (ping 5 s, poll offers 3 s; accept 80% / reject 15% / ignore 5%); ping-only fleet 0; history 50000 orders

## Verdict: correctness **PASS** · performance **FAIL** · valid **NO**

**Performance problems:**
- order_create: p95 26299.1 ms / p99 39157.6 ms
- payment_webhook: p95 26998.3 ms / p99 32728.8 ms
- status_accept: p95 24826.7 ms / p99 49959.0 ms
- status_ready: p95 23475.8 ms / p99 28205.6 ms
- status_picked_up: p95 30419.3 ms / p99 38588.6 ms
- status_delivered: p95 26314.5 ms / p99 39346.3 ms
- ping: p95 179939.9 ms / p99 208556.6 ms
- order_get: p95 28775.7 ms / p99 42944.8 ms
- eta_get: p95 24281.1 ms / p99 35777.7 ms

**Validity problems:**
- load generator CPU reached 100% of a core

Orders: offered 0.6/s (Poisson; 112 arrivals scheduled in the window), 112 placed = 0.622/s achieved (equivalent to 53,741 orders/day at this sustained rate).

## Endpoints (measured window; latency from the scheduled send time)

| endpoint | requests | rate/s | p50 ms | p95 ms | p99 ms | max ms | unexpected | expected 409 | 4xx |
|---|---|---|---|---|---|---|---|---|---|
| eta_get | 413 | 2.29 | 5106.3 | 24281.1 | 35777.7 | 56293.8 | 0 | 0 | 0 |
| offer_accept | 113 | 0.63 | 6323.2 | 26023.0 | 35153.5 | 39373.5 | 0 | 14 | 0 |
| offer_reject | 18 | 0.1 | 4246.2 | 33375.6 | 33375.6 | 33375.6 | 0 | 2 | 0 |
| offers_poll | 7882 | 43.79 | 192906.8 | 255679.6 | 275322.6 | 321820.4 | 0 | 0 | 0 |
| order_cancel | 1 | 0.01 | 12571.3 | 12571.3 | 12571.3 | 12571.3 | 0 | 0 | 0 |
| order_create | 112 | 0.62 | 4844.6 | 26299.1 | 39157.6 | 50354.4 | 0 | 0 | 0 |
| order_get | 431 | 2.39 | 5715.6 | 28775.7 | 42944.8 | 68434.5 | 0 | 0 | 0 |
| payment_webhook | 110 | 0.61 | 5918.5 | 26998.3 | 32728.8 | 36705.3 | 0 | 0 | 0 |
| ping | 10476 | 58.2 | 109693.5 | 179939.9 | 208556.6 | 250428.9 | 0 | 0 | 0 |
| status_accept | 111 | 0.62 | 5445.9 | 24826.7 | 49959.0 | 74227.8 | 0 | 0 | 0 |
| status_delivered | 85 | 0.47 | 5971.5 | 26314.5 | 39346.3 | 39346.3 | 0 | 0 | 0 |
| status_picked_up | 97 | 0.54 | 7879.5 | 30419.3 | 38588.6 | 38588.6 | 0 | 0 | 0 |
| status_ready | 106 | 0.59 | 4851.6 | 23475.8 | 28205.6 | 31973.2 | 0 | 0 | 0 |
| support_ask | 2 | 0.01 | 2988.8 | 8494.1 | 8494.1 | 8494.1 | 0 | 0 | 0 |

## Dispatch and orders (server timestamps)

| measure | n | p50 s | p95 s | p99 s |
|---|---|---|---|---|
| ready_to_first_offer | 108 | 0.27 | 0.53 | 0.58 |
| ready_to_assigned | 108 | 18.52 | 66.28 | 102.83 |
| placed_to_delivered | 109 | 97.5 | 159.94 | 167.0 |

Final statuses: {'DELIVERED': 143, 'CANCELLED': 1} · unfinished after drain: 0 · rider counters after drain: {'reserved': 0, 'active_load': 0, 'dead_jobs': 0}
Drain: {'seconds': 163.3, 'flows_unfinished': 0, 'deliveries_started': 143, 'deliveries_unfinished': 0, 'offer_loops_not_stopped': 0, 'quiescent': True, 'assigned_still_open_count': 0, 'assigned_without_delivery_task': [], 'assigned_without_delivery_task_count': 0, 'pending_offers_after_boundary': 0, 'task_failures': {}} · unexpected 409s: none

## Audits

- after seed: ok=True, took 0.43 s, violations={'rider_counters_match': 0, 'rider_within_capacity': 0, 'assignment_matches_accepted_offer': 0, 'one_accepted_offer_per_order': 0, 'no_late_acceptance': 0, 'open_offer_has_timeout_job': 0, 'waiting_order_is_being_dispatched': 0, 'event_log_gap_free': 0}
- mid-run: ok=True, took 1.27 s, violations={'rider_counters_match': 0, 'rider_within_capacity': 0, 'assignment_matches_accepted_offer': 0, 'one_accepted_offer_per_order': 0, 'no_late_acceptance': 0, 'open_offer_has_timeout_job': 0, 'waiting_order_is_being_dispatched': 0, 'event_log_gap_free': 0}
- after drain: ok=True, took 0.3 s, violations={'rider_counters_match': 0, 'rider_within_capacity': 0, 'assignment_matches_accepted_offer': 0, 'one_accepted_offer_per_order': 0, 'no_late_acceptance': 0, 'open_offer_has_timeout_job': 0, 'waiting_order_is_being_dispatched': 0, 'event_log_gap_free': 0}

## Resources and queue

- Job queue: {'growing': False, 'median_due_first_third': 0, 'median_due_last_third': 0, 'max_due': 2}
- Peak resources: {'api_cpu': 0.604, 'api_rss_mb': 216.0, 'worker1_cpu': 0.024, 'worker2_cpu': 0.023, 'conns': 30, 'lock_waits': 0, 'due_jobs': 2, 'running_jobs': 0, 'deadlocks': 0}
- Load generator CPU (share of one core): max 100%; ping-only fleet process: {}
- SSE: {'streams': 7, 'eta_frames': 42, 'end_frames': 7}

## What this run does NOT show

- Production capacity: this ran on the machine above, not on the Azure VM.
- Real traffic shape: the arrival rate is a chosen tier; the 15% busiest-hour share is an assumption.
- Network latency: client and server share one machine (localhost).
- A full day of operation: one tier of the stated duration, not a 24 h soak.
