# Load test 20261226T104302Z-2d59d9 — peak-fleet40

- Commit `9329845` · started 2026-12-26 10:43:02 UTC
- Machine: Intel(R) Core(TM) i7-7600U CPU @ 2.80GHz, 4 logical CPUs, 3858 MB RAM; Docker: 4 CPUs, 4045983744 bytes
- Processes: 2 API (uvicorn, no reload), 2 workers; DB pool app default (10 + 5 overflow) per process
- Workload: 2.1 orders/s offered (Poisson), 60 s warm-up + 600 s measured; fleet 40 riders (ping 5 s, poll offers 3 s; accept 80% / reject 15% / ignore 5%); ping-only fleet 0; history 50000 orders

## Verdict: correctness **PASS** · performance **PASS** · valid **yes**

Orders: offered 2.1/s (Poisson; 1240 arrivals scheduled in the window), 1240 placed = 2.067/s achieved (equivalent to 178,589 orders/day at this sustained rate).

## Endpoints (measured window; latency from the scheduled send time)

| endpoint | requests | rate/s | p50 ms | p95 ms | p99 ms | max ms | unexpected | expected 409 | 4xx |
|---|---|---|---|---|---|---|---|---|---|
| eta_get | 4245 | 7.08 | 18.5 | 69.2 | 315.4 | 2573.6 | 0 | 0 | 0 |
| offer_accept | 1219 | 2.03 | 39.2 | 135.4 | 458.5 | 1860.1 | 0 | 0 | 0 |
| offer_reject | 232 | 0.39 | 37.7 | 165.6 | 475.5 | 867.6 | 0 | 0 | 0 |
| offers_poll | 8000 | 13.33 | 31.0 | 101.4 | 577.2 | 2127.6 | 0 | 0 | 0 |
| order_cancel | 29 | 0.05 | 51.1 | 336.4 | 1051.4 | 1051.4 | 0 | 0 | 0 |
| order_create | 1240 | 2.07 | 66.6 | 229.6 | 688.8 | 1999.4 | 0 | 0 | 0 |
| order_get | 4245 | 7.08 | 41.1 | 112.3 | 560.1 | 3009.0 | 0 | 0 | 0 |
| payment_webhook | 1211 | 2.02 | 57.9 | 152.5 | 540.3 | 1093.2 | 0 | 0 | 0 |
| ping | 4800 | 8.0 | 41.9 | 147.9 | 678.2 | 3009.0 | 0 | 0 | 0 |
| status_accept | 1214 | 2.02 | 57.6 | 135.8 | 512.3 | 1786.6 | 0 | 0 | 0 |
| status_delivered | 1230 | 2.05 | 58.5 | 157.7 | 468.6 | 1819.4 | 0 | 0 | 0 |
| status_picked_up | 1221 | 2.04 | 58.7 | 180.1 | 890.2 | 3107.5 | 0 | 0 | 0 |
| status_ready | 1218 | 2.03 | 62.3 | 174.0 | 844.9 | 2207.5 | 0 | 0 | 0 |
| support_ask | 6 | 0.01 | 29.8 | 60.0 | 60.0 | 60.0 | 0 | 0 | 0 |

## Dispatch and orders (server timestamps)

| measure | n | p50 s | p95 s | p99 s |
|---|---|---|---|---|
| ready_to_first_offer | 1218 | 0.3 | 0.59 | 0.73 |
| ready_to_assigned | 1218 | 2.32 | 32.38 | 35.21 |
| placed_to_delivered | 1211 | 31.41 | 58.2 | 70.34 |

Final statuses: {'DELIVERED': 1340, 'CANCELLED': 31} · unfinished after drain: 0 · rider counters after drain: {'reserved': 0, 'active_load': 0, 'dead_jobs': 0}
Drain: {'seconds': 50.0, 'flows_unfinished': 0, 'deliveries_started': 1340, 'deliveries_unfinished': 0, 'offer_loops_not_stopped': 0, 'quiescent': True, 'assigned_still_open_count': 0, 'assigned_without_delivery_task': [], 'assigned_without_delivery_task_count': 0, 'pending_offers_after_boundary': 0, 'task_failures': {}} · unexpected 409s: none

## Audits

- after seed: ok=True, took 0.74 s, violations={'rider_counters_match': 0, 'rider_within_capacity': 0, 'assignment_matches_accepted_offer': 0, 'one_accepted_offer_per_order': 0, 'no_late_acceptance': 0, 'open_offer_has_timeout_job': 0, 'waiting_order_is_being_dispatched': 0, 'event_log_gap_free': 0}
- mid-run: ok=True, took 0.69 s, violations={'rider_counters_match': 0, 'rider_within_capacity': 0, 'assignment_matches_accepted_offer': 0, 'one_accepted_offer_per_order': 0, 'no_late_acceptance': 0, 'open_offer_has_timeout_job': 0, 'waiting_order_is_being_dispatched': 0, 'event_log_gap_free': 0}
- after drain: ok=True, took 0.34 s, violations={'rider_counters_match': 0, 'rider_within_capacity': 0, 'assignment_matches_accepted_offer': 0, 'one_accepted_offer_per_order': 0, 'no_late_acceptance': 0, 'open_offer_has_timeout_job': 0, 'waiting_order_is_being_dispatched': 0, 'event_log_gap_free': 0}

## Resources and queue

- Job queue: {'growing': False, 'median_due_first_third': 0, 'median_due_last_third': 0, 'max_due': 5}
- Peak resources: {'api_cpu': 0.679, 'api_rss_mb': 216.1, 'worker1_cpu': 0.07, 'worker2_cpu': 0.064, 'conns': 31, 'lock_waits': 0, 'due_jobs': 5, 'running_jobs': 2, 'deadlocks': 0}
- Load generator CPU (share of one core): max 67%; ping-only fleet process: {}
- SSE: {'streams': 130, 'eta_frames': 767, 'end_frames': 130}

## What this run does NOT show

- Production capacity: this ran on the machine above, not on the Azure VM.
- Real traffic shape: the arrival rate is a chosen tier; the 15% busiest-hour share is an assumption.
- Network latency: client and server share one machine (localhost).
- A full day of operation: one tier of the stated duration, not a 24 h soak.
