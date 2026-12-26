# Load test 20261226T100945Z-4f49aa — avg-sanity-fleet80

- Commit `9329845` · started 2026-12-26 10:09:45 UTC
- Machine: Intel(R) Core(TM) i7-7600U CPU @ 2.80GHz, 4 logical CPUs, 3858 MB RAM; Docker: 4 CPUs, 4045983744 bytes
- Processes: 2 API (uvicorn, no reload), 2 workers; DB pool app default (10 + 5 overflow) per process
- Workload: 0.6 orders/s offered (Poisson), 60 s warm-up + 180 s measured; fleet 80 riders (ping 5 s, poll offers 3 s; accept 80% / reject 15% / ignore 5%); ping-only fleet 0; history 50000 orders

## Verdict: correctness **PASS** · performance **PASS** · valid **yes**

Orders: offered 0.6/s (Poisson; 107 arrivals scheduled in the window), 107 placed = 0.594/s achieved (equivalent to 51,322 orders/day at this sustained rate).

## Endpoints (measured window; latency from the scheduled send time)

| endpoint | requests | rate/s | p50 ms | p95 ms | p99 ms | max ms | unexpected | expected 409 | 4xx |
|---|---|---|---|---|---|---|---|---|---|
| eta_get | 373 | 2.07 | 20.4 | 95.6 | 420.7 | 1772.3 | 0 | 0 | 0 |
| offer_accept | 110 | 0.61 | 40.9 | 101.3 | 257.5 | 304.0 | 0 | 0 | 0 |
| offer_reject | 19 | 0.11 | 41.4 | 534.4 | 534.4 | 534.4 | 0 | 0 | 0 |
| offers_poll | 4800 | 26.67 | 32.6 | 118.9 | 440.6 | 1704.3 | 0 | 0 | 0 |
| order_cancel | 1 | 0.01 | 76.8 | 76.8 | 76.8 | 76.8 | 0 | 0 | 0 |
| order_create | 107 | 0.59 | 72.4 | 147.3 | 438.7 | 502.2 | 0 | 0 | 0 |
| order_get | 373 | 2.07 | 42.1 | 144.9 | 714.7 | 1619.8 | 0 | 0 | 0 |
| payment_webhook | 107 | 0.59 | 62.2 | 160.0 | 303.2 | 357.2 | 0 | 0 | 0 |
| ping | 2880 | 16.0 | 42.2 | 161.9 | 567.1 | 1197.8 | 0 | 0 | 0 |
| status_accept | 107 | 0.59 | 62.7 | 259.2 | 655.1 | 933.2 | 0 | 0 | 0 |
| status_delivered | 114 | 0.63 | 63.8 | 212.0 | 561.3 | 726.0 | 0 | 0 | 0 |
| status_picked_up | 109 | 0.61 | 53.9 | 173.1 | 927.6 | 1716.7 | 0 | 0 | 0 |
| status_ready | 109 | 0.61 | 67.2 | 238.3 | 369.2 | 553.9 | 0 | 0 | 0 |
| support_ask | 2 | 0.01 | 64.0 | 136.6 | 136.6 | 136.6 | 0 | 0 | 0 |

## Dispatch and orders (server timestamps)

| measure | n | p50 s | p95 s | p99 s |
|---|---|---|---|---|
| ready_to_first_offer | 109 | 0.35 | 0.61 | 0.8 |
| ready_to_assigned | 109 | 2.05 | 5.3 | 32.63 |
| placed_to_delivered | 106 | 32.21 | 41.69 | 68.72 |

Final statuses: {'DELIVERED': 142, 'CANCELLED': 1} · unfinished after drain: 0 · rider counters after drain: {'reserved': 0, 'active_load': 0, 'dead_jobs': 0}
Drain: {'seconds': 38.6, 'flows_unfinished': 0, 'deliveries_started': 142, 'deliveries_unfinished': 0, 'offer_loops_not_stopped': 0, 'quiescent': True, 'assigned_still_open_count': 0, 'assigned_without_delivery_task': [], 'assigned_without_delivery_task_count': 0, 'pending_offers_after_boundary': 0, 'task_failures': {}} · unexpected 409s: none

## Audits

- after seed: ok=True, took 0.55 s, violations={'rider_counters_match': 0, 'rider_within_capacity': 0, 'assignment_matches_accepted_offer': 0, 'one_accepted_offer_per_order': 0, 'no_late_acceptance': 0, 'open_offer_has_timeout_job': 0, 'waiting_order_is_being_dispatched': 0, 'event_log_gap_free': 0}
- mid-run: ok=True, took 0.43 s, violations={'rider_counters_match': 0, 'rider_within_capacity': 0, 'assignment_matches_accepted_offer': 0, 'one_accepted_offer_per_order': 0, 'no_late_acceptance': 0, 'open_offer_has_timeout_job': 0, 'waiting_order_is_being_dispatched': 0, 'event_log_gap_free': 0}
- after drain: ok=True, took 0.49 s, violations={'rider_counters_match': 0, 'rider_within_capacity': 0, 'assignment_matches_accepted_offer': 0, 'one_accepted_offer_per_order': 0, 'no_late_acceptance': 0, 'open_offer_has_timeout_job': 0, 'waiting_order_is_being_dispatched': 0, 'event_log_gap_free': 0}

## Resources and queue

- Job queue: {'growing': False, 'median_due_first_third': 0, 'median_due_last_third': 0, 'max_due': 2}
- Peak resources: {'api_cpu': 0.62, 'api_rss_mb': 214.2, 'worker1_cpu': 0.035, 'worker2_cpu': 0.041, 'conns': 31, 'lock_waits': 0, 'due_jobs': 2, 'running_jobs': 2, 'deadlocks': 0}
- Load generator CPU (share of one core): max 54%; ping-only fleet process: {}
- SSE: {'streams': 15, 'eta_frames': 90, 'end_frames': 15}

## What this run does NOT show

- Production capacity: this ran on the machine above, not on the Azure VM.
- Real traffic shape: the arrival rate is a chosen tier; the 15% busiest-hour share is an assumption.
- Network latency: client and server share one machine (localhost).
- A full day of operation: one tier of the stated duration, not a 24 h soak.
