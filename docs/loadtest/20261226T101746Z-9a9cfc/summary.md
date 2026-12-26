# Load test 20261226T101746Z-9a9cfc — peak

- Commit `9329845` · started 2026-12-26 10:17:46 UTC
- Machine: Intel(R) Core(TM) i7-7600U CPU @ 2.80GHz, 4 logical CPUs, 3858 MB RAM; Docker: 4 CPUs, 4045983744 bytes
- Processes: 2 API (uvicorn, no reload), 2 workers; DB pool app default (10 + 5 overflow) per process
- Workload: 2.1 orders/s offered (Poisson), 60 s warm-up + 900 s measured; fleet 80 riders (ping 5 s, poll offers 3 s; accept 80% / reject 15% / ignore 5%); ping-only fleet 0; history 50000 orders

## Verdict: correctness **PASS** · performance **FAIL** · valid **NO**

**Performance problems:**
- order_create: p95 8092.9 ms / p99 16256.7 ms
- payment_webhook: p95 8390.8 ms / p99 18382.2 ms
- status_accept: p95 8125.0 ms / p99 18182.9 ms
- status_ready: p95 8593.6 ms / p99 17705.8 ms
- status_picked_up: p95 7364.2 ms / p99 16139.6 ms
- status_delivered: p95 7819.5 ms / p99 17268.9 ms
- ping: p95 22766.5 ms / p99 41049.1 ms
- order_get: p95 8223.4 ms / p99 16305.3 ms
- eta_get: p95 7178.0 ms / p99 15532.6 ms

**Validity problems:**
- load generator CPU reached 98% of a core

Orders: offered 2.1/s (Poisson; 1845 arrivals scheduled in the window), 1845 placed = 2.05/s achieved (equivalent to 177,120 orders/day at this sustained rate).

## Endpoints (measured window; latency from the scheduled send time)

| endpoint | requests | rate/s | p50 ms | p95 ms | p99 ms | max ms | unexpected | expected 409 | 4xx |
|---|---|---|---|---|---|---|---|---|---|
| eta_get | 6524 | 7.25 | 16.8 | 7178.0 | 15532.6 | 51066.3 | 0 | 0 | 0 |
| offer_accept | 1846 | 2.05 | 31.8 | 5871.3 | 15835.0 | 56887.8 | 0 | 6 | 0 |
| offer_reject | 341 | 0.38 | 29.2 | 6627.1 | 11849.2 | 21612.1 | 0 | 1 | 0 |
| offers_poll | 24000 | 26.67 | 31.9 | 55457.8 | 78506.0 | 105376.5 | 0 | 0 | 0 |
| order_cancel | 37 | 0.04 | 58.3 | 3202.7 | 6529.8 | 6529.8 | 0 | 0 | 0 |
| order_create | 1845 | 2.05 | 57.9 | 8092.9 | 16256.7 | 30971.1 | 0 | 0 | 0 |
| order_get | 6486 | 7.21 | 37.6 | 8223.4 | 16305.3 | 46574.4 | 0 | 0 | 0 |
| payment_webhook | 1822 | 2.02 | 48.1 | 8390.8 | 18382.2 | 38517.5 | 0 | 0 | 0 |
| ping | 14400 | 16.0 | 39.6 | 22766.5 | 41049.1 | 73420.4 | 0 | 0 | 0 |
| status_accept | 1831 | 2.03 | 48.9 | 8125.0 | 18182.9 | 35677.8 | 0 | 0 | 0 |
| status_delivered | 1839 | 2.04 | 50.2 | 7819.5 | 17268.9 | 31541.9 | 0 | 0 | 0 |
| status_picked_up | 1839 | 2.04 | 51.0 | 7364.2 | 16139.6 | 24992.3 | 0 | 0 | 0 |
| status_ready | 1831 | 2.03 | 52.4 | 8593.6 | 17705.8 | 27545.2 | 0 | 0 | 0 |
| support_ask | 24 | 0.03 | 18.7 | 3398.7 | 5531.8 | 5531.8 | 0 | 0 | 0 |

## Dispatch and orders (server timestamps)

| measure | n | p50 s | p95 s | p99 s |
|---|---|---|---|---|
| ready_to_first_offer | 1836 | 0.3 | 0.56 | 0.8 |
| ready_to_assigned | 1836 | 2.65 | 32.4 | 42.94 |
| placed_to_delivered | 1824 | 35.37 | 78.25 | 103.06 |

Final statuses: {'DELIVERED': 1960, 'CANCELLED': 40} · unfinished after drain: 0 · rider counters after drain: {'reserved': 0, 'active_load': 0, 'dead_jobs': 0}
Drain: {'seconds': 58.2, 'flows_unfinished': 0, 'deliveries_started': 1960, 'deliveries_unfinished': 0, 'offer_loops_not_stopped': 0, 'quiescent': True, 'assigned_still_open_count': 0, 'assigned_without_delivery_task': [], 'assigned_without_delivery_task_count': 0, 'pending_offers_after_boundary': 0, 'task_failures': {}} · unexpected 409s: none

## Audits

- after seed: ok=True, took 0.47 s, violations={'rider_counters_match': 0, 'rider_within_capacity': 0, 'assignment_matches_accepted_offer': 0, 'one_accepted_offer_per_order': 0, 'no_late_acceptance': 0, 'open_offer_has_timeout_job': 0, 'waiting_order_is_being_dispatched': 0, 'event_log_gap_free': 0}
- mid-run: ok=True, took 0.29 s, violations={'rider_counters_match': 0, 'rider_within_capacity': 0, 'assignment_matches_accepted_offer': 0, 'one_accepted_offer_per_order': 0, 'no_late_acceptance': 0, 'open_offer_has_timeout_job': 0, 'waiting_order_is_being_dispatched': 0, 'event_log_gap_free': 0}
- after drain: ok=True, took 0.2 s, violations={'rider_counters_match': 0, 'rider_within_capacity': 0, 'assignment_matches_accepted_offer': 0, 'one_accepted_offer_per_order': 0, 'no_late_acceptance': 0, 'open_offer_has_timeout_job': 0, 'waiting_order_is_being_dispatched': 0, 'event_log_gap_free': 0}

## Resources and queue

- Job queue: {'growing': False, 'median_due_first_third': 0, 'median_due_last_third': 1, 'max_due': 7}
- Peak resources: {'api_cpu': 0.882, 'api_rss_mb': 219.3, 'worker1_cpu': 0.094, 'worker2_cpu': 0.09, 'conns': 35, 'lock_waits': 2, 'due_jobs': 7, 'running_jobs': 6, 'deadlocks': 0}
- Load generator CPU (share of one core): max 98%; ping-only fleet process: {}
- SSE: {'streams': 184, 'eta_frames': 1085, 'end_frames': 184}

## What this run does NOT show

- Production capacity: this ran on the machine above, not on the Azure VM.
- Real traffic shape: the arrival rate is a chosen tier; the 15% busiest-hour share is an assumption.
- Network latency: client and server share one machine (localhost).
- A full day of operation: one tier of the stated duration, not a 24 h soak.
