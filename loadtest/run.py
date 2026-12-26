# ruff: noqa: ASYNC220, ASYNC221, ASYNC230, S311, SIM115
# Load-test tool, not application code: files and subprocesses are opened during setup/teardown or for
# tiny /proc reads every 5 s (never inside a measured request); `random` drives a synthetic workload,
# not security.
"""Tomato Live load test: one tier per run, fully isolated, every number saved with the run.

    .venv/bin/python -m loadtest.run --orders-per-sec 2.1 --duration 900 --label peak

What one run does (see loadtest/README.md):
 1. Safety: refuses anything but localhost, the database `tomato_load` and Redis database 2.
 2. Recreates `tomato_load`, migrates it, flushes Redis db 2. Never touches `tomato`, `tomato_test` or prod.
 3. Starts its own API (uvicorn, N processes, no --reload) and M worker processes on that database.
 4. Creates synthetic actors through the eval hook; seeds one day of COMPLETED history; audit must be clean.
 5. Scenario A: Poisson order arrivals through the real lifecycle (signed webhooks, restaurant, worker
    dispatch, riders accepting / rejecting / ignoring offers, pickup, delivery, customer polling and SSE).
    Optional Scenario B (--ping-riders): a separate process with a ping-only fleet.
 6. Drains in-flight orders, audits again, measures dispatch from server timestamps, stops everything.
 7. Writes docs/loadtest/<run_id>/: meta.json, summary.json, summary.md, requests.csv.gz, resources.csv.
Correctness and performance are judged separately; a run that fails correctness is never a success.
"""

import argparse
import asyncio
import contextlib
import csv
import gzip
import hashlib
import hmac
import json
import os
import platform
import random
import secrets
import signal
import socket
import subprocess
import sys
import time
import uuid
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import asyncpg
import httpx
import redis.asyncio as aioredis

from loadtest.common import (
    LOAD_DB,
    ROW_HEADER,
    UNEXPECTED,
    Clock,
    CpuMeter,
    Recorder,
    classify,
    percentile,
    refuse_production_environment,
    require_load_database,
    require_load_redis,
    require_local,
    require_shared_monotonic,
    summarize,
)
from loadtest.seed import seed_history

ROOT = Path(__file__).resolve().parent.parent
VENV = ROOT / ".venv" / "bin"
PG_ADMIN_DSN = "postgresql://tomato:tomato@localhost:5432/postgres"
LOAD_DSN = f"postgresql://tomato:tomato@localhost:5432/{LOAD_DB}"
LOAD_REDIS = "redis://localhost:6379/2"
WEBHOOK_SECRET = "whsec_aiopen_r2_test"  # noqa: S105 - the brief's mandated value; local default
BENGALURU = (12.9716, 77.5946)
TERMINAL = {"DELIVERED", "CANCELLED"}
# Declared BEFORE running (our own targets; the brief gives none).
TARGETS = {
    "p95_ms": 300.0,
    "p99_ms": 1000.0,
    "dispatch_p95_s": 2.0,
    "unexpected_rate": 0.001,
    "generator_cpu_max": 0.85,
}
KEY_LABELS = [
    "order_create",
    "payment_webhook",
    "status_accept",
    "status_ready",
    "status_picked_up",
    "status_delivered",
    "ping",
    "ping_fleet",
    "order_get",
    "eta_get",
]


CLOCK = Clock()  # anchored once at process start; the Scenario B process receives THIS anchor


class QuiescenceError(RuntimeError):
    """Work tried to start after the drain boundary: the run cannot be trusted."""


def now() -> float:
    """Epoch seconds for SCHEDULING and WINDOWS (shared with the Scenario B process and the database),
    advancing with the monotonic clock. Request DURATIONS never use this: see World.call."""
    return CLOCK.epoch()


# ---------- environment and processes ----------
def app_env(args) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith(("DATABASE_", "REDIS_", "GEMINI_"))}
    env.update(
        DATABASE_URL=LOAD_DSN,
        REDIS_URL=LOAD_REDIS,
        EVAL_ENABLED="true",
        AUTO_ACCEPT_ON_PAYMENT="false",
        APP_ENV="local",
        LOG_LEVEL="INFO",
        GEMINI_API_KEY="",  # support answers stay deterministic: no free quota used, AI not measured
        PAYMENT_WEBHOOK_SECRET=WEBHOOK_SECRET,
    )
    return env


def git(*a: str) -> str:
    return subprocess.run(["git", *a], cwd=ROOT, capture_output=True, text=True).stdout.strip()  # noqa: S603, S607


def machine_info() -> dict:
    mem = next((ln for ln in open("/proc/meminfo") if ln.startswith("MemTotal")), "").split()
    cpu = next(
        (ln.split(":", 1)[1].strip() for ln in open("/proc/cpuinfo") if ln.startswith("model name")), ""
    )
    try:
        docker = subprocess.run(
            ["docker", "info", "--format", "{{.NCPU}} CPUs, {{.MemTotal}} bytes"],  # noqa: S607
            capture_output=True,
            text=True,
            timeout=20,
        ).stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        docker = "unavailable"
    return {
        "cpu_model": cpu,
        "logical_cpus": os.cpu_count(),
        "mem_total_kb": int(mem[1]) if mem else None,
        "kernel": platform.release(),
        "python": platform.python_version(),
        "docker": docker,
    }


async def reset_database() -> None:
    require_load_database(LOAD_DSN)
    conn = await asyncpg.connect(PG_ADMIN_DSN)
    try:
        await conn.execute(f'DROP DATABASE IF EXISTS "{LOAD_DB}" WITH (FORCE)')
        await conn.execute(f'CREATE DATABASE "{LOAD_DB}"')
    finally:
        await conn.close()
    r = aioredis.from_url(LOAD_REDIS)
    if r.connection_pool.connection_kwargs.get("db") != 2:  # explicit, so `python -O` cannot remove it
        await r.aclose()
        raise SystemExit("refusing to flush: the load-test Redis connection is not database 2")
    await r.flushdb()
    await r.aclose()


def start(cmd: list[str], env: dict | None, log: Path) -> subprocess.Popen:
    # Its own process group, so stop() also reaches uvicorn's worker processes even if the master dies.
    return subprocess.Popen(  # noqa: S603
        cmd, cwd=ROOT, env=env, stdout=open(log, "w"), stderr=subprocess.STDOUT, start_new_session=True
    )


def stop(procs: list[subprocess.Popen]) -> None:
    """SIGTERM every group, wait up to 20 s, then SIGKILL the group. Safe to call twice."""
    for p in procs:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(p.pid, signal.SIGTERM)
    for p in procs:
        with contextlib.suppress(subprocess.TimeoutExpired):
            p.wait(timeout=20)
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(p.pid, signal.SIGKILL)  # stragglers in the group (e.g. uvicorn workers)
        with contextlib.suppress(subprocess.TimeoutExpired):
            p.wait(timeout=5)


def port_is_free(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        # As uvicorn binds: a port left in TIME_WAIT by the previous run is free; one with a LISTENING
        # socket (another service) still fails to bind on Linux, which is what this guard is for.
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def listening_pids(port: int) -> set[int]:
    """PIDs that own a LISTEN socket on this TCP port (from /proc/net/tcp{,6} and /proc/<pid>/fd)."""
    inodes = set()
    for table in ("/proc/net/tcp", "/proc/net/tcp6"):
        with contextlib.suppress(OSError):
            for line in open(table).read().splitlines()[1:]:
                f = line.split()
                if int(f[1].rsplit(":", 1)[1], 16) == port and f[3] == "0A":  # 0A = LISTEN
                    inodes.add(f[9])
    pids = set()
    for p in Path("/proc").iterdir():
        if not p.name.isdigit():
            continue
        with contextlib.suppress(OSError):
            for fd in (p / "fd").iterdir():
                link = os.readlink(fd)
                if link.startswith("socket:[") and link[8:-1] in inodes:
                    pids.add(int(p.name))
                    break
    return pids


def descendants(pid: int) -> list[int]:
    out, frontier = [], [pid]
    while frontier:
        parent = frontier.pop()
        for p in Path("/proc").iterdir():
            if p.name.isdigit():
                try:
                    if int(open(p / "stat").read().rsplit(")", 1)[1].split()[1]) == parent:
                        out.append(int(p.name))
                        frontier.append(int(p.name))
                except (OSError, IndexError, ValueError):
                    pass
    return out


def proc_cpu_rss(pids: list[int]) -> tuple[float, int]:
    ticks, rss = 0.0, 0
    for pid in pids:
        try:
            f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
            ticks += int(f[11]) + int(f[12])
            rss += int(f[21]) * os.sysconf("SC_PAGE_SIZE")
        except (OSError, IndexError, ValueError):
            pass
    return ticks / os.sysconf("SC_CLK_TCK"), rss


# ---------- the workload ----------
class World:
    def __init__(self, args, client: httpx.AsyncClient, rec: Recorder) -> None:
        self.args, self.c, self.rec = args, client, rec
        self.orders: dict[str, dict] = {}
        self.arrivals: list[float] = []  # every scheduled arrival, successful or not
        self.deliveries: list[asyncio.Task] = []  # tracked, so the drain and the final audit wait for them
        self.delivery_orders: set[str] = set()  # order ids that have a delivery task (for reconciliation)
        self.deliveries_frozen = False  # set once every offer loop has ended: no delivery may start after
        self.stop_riders = asyncio.Event()
        # Set at the quiescence boundary: offer loops finish their current step and return without
        # accepting anything new, so once they have all returned no delivery can be created.
        self.stop_accepting = asyncio.Event()
        self.rng = random.Random(args.seed)
        self.restaurants: list[dict] = []
        self.customers: list[dict] = []
        self.fleet: list[dict] = []
        self.sse = {"streams": 0, "eta_frames": 0, "end_frames": 0}

    async def call(
        self, label: str, method: str, url: str, token: str | None, scheduled: float | None = None, **kw
    ) -> httpx.Response | None:
        scheduled = now() if scheduled is None else scheduled  # epoch: for the measured-window filter
        scheduled_mono = CLOCK.to_mono(scheduled)  # monotonic: for the latency
        if (delay := scheduled_mono - CLOCK.mono()) > 0:
            await asyncio.sleep(delay)
        headers = kw.pop("headers", {})
        if token:
            headers["Authorization"] = f"Bearer {token}"
        started = CLOCK.mono()
        resp, code = None, ""
        try:
            resp = await self.c.request(method, url, headers=headers, **kw)
            status: int | str = resp.status_code
            if resp.status_code >= 400:
                with contextlib.suppress(ValueError, KeyError, TypeError):
                    code = str(resp.json()["error"]["code"])  # judged by its error code, not just 409
        except httpx.TimeoutException:
            status = "timeout"
        except httpx.HTTPError:
            status = "conn_error"
        self.rec.add(label, scheduled, scheduled_mono, started, CLOCK.mono(), status, code)
        return resp

    # --- customers, restaurants, payments ---
    async def order_flow(self, scheduled: float) -> None:
        rng = self.rng
        cust, rest = rng.choice(self.customers), rng.choice(self.restaurants)
        lat = BENGALURU[0] + rng.uniform(-0.035, 0.035)
        lng = BENGALURU[1] + rng.uniform(-0.035, 0.035)
        body = {
            "restaurant_id": rest["id"],
            "items": [{"name": "Idli", "qty": 2, "unit_price": 40.00}],
            "delivery": {"lat": lat, "lng": lng},
        }
        r = await self.call(
            "order_create",
            "POST",
            "/api/orders",
            cust["token"],
            scheduled,
            json=body,
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        if r is None or r.status_code != 201:
            return
        order = r.json()
        oid = order["id"]
        self.orders[oid] = {"scheduled": scheduled, "customer": cust}
        watcher = asyncio.create_task(self.customer_watch(oid, cust))
        t = now()
        # 2%: the customer cancels BEFORE paying (the branch returns before the webhook is sent; a customer
        # may only cancel a PLACED order). These orders end CANCELLED and unpaid.
        if rng.random() < 0.02:
            await self.call(
                "order_cancel",
                "POST",
                f"/api/orders/{oid}/status",
                cust["token"],
                t + 1,
                json={"status": "CANCELLED", "reason": "changed my mind"},
            )
            await watcher
            return
        raw = json.dumps(
            {
                "id": f"evt_{uuid.uuid4().hex}",
                "type": "payment.succeeded",
                "data": {"order_id": oid, "amount": float(order["total"])},
            }
        )
        ts = int(time.time())  # real wall clock on purpose: the server checks the signature's age
        sig = hmac.new(WEBHOOK_SECRET.encode(), f"{ts}.{raw}".encode(), hashlib.sha256).hexdigest()
        await self.call(
            "payment_webhook",
            "POST",
            "/api/payments/webhook",
            None,
            t + 0.5,
            content=raw,
            headers={"X-Signature": f"t={ts},v1={sig}", "Content-Type": "application/json"},
        )
        t = now()
        await self.call(
            "status_accept",
            "POST",
            f"/api/orders/{oid}/status",
            rest["token"],
            t + rng.uniform(1, 3),
            json={"status": "ACCEPTED"},
        )
        if rng.random() < 0.01:
            await self.call(
                "support_ask",
                "POST",
                "/api/support/ask",
                cust["token"],
                json={"order_id": oid, "question": "where is my order?"},
            )
        t = now()
        await self.call(
            "status_ready",
            "POST",
            f"/api/orders/{oid}/status",
            rest["token"],
            t + rng.uniform(5, 20),
            json={"status": "READY"},
        )
        await watcher

    async def customer_watch(self, oid: str, cust: dict) -> None:
        if self.rng.random() < 0.10:
            await self.stream(oid, cust)
            return
        while not self.stop_riders.is_set():
            await asyncio.sleep(10)
            r = await self.call("order_get", "GET", f"/api/orders/{oid}", cust["token"])
            await self.call("eta_get", "GET", f"/api/orders/{oid}/eta", cust["token"])
            if r is not None and r.status_code == 200 and r.json()["status"] in TERMINAL:
                return

    async def stream(self, oid: str, cust: dict) -> None:
        self.sse["streams"] += 1
        headers = {"Authorization": f"Bearer {cust['token']}"}
        with contextlib.suppress(httpx.HTTPError, TimeoutError):
            async with self.c.stream(
                "GET",
                f"/api/orders/{oid}/track?include=eta",
                headers=headers,
                timeout=httpx.Timeout(10, read=None),
            ) as r:
                async for line in r.aiter_lines():
                    if line == "event: eta":
                        self.sse["eta_frames"] += 1
                    elif line == "event: end":
                        self.sse["end_frames"] += 1
                        return
                    if self.stop_riders.is_set():
                        return

    # --- riders (Scenario A fleet: ping, poll offers, decide, deliver) ---
    async def rider_ping_loop(self, rd: dict) -> None:
        scheduled = now() + self.rng.uniform(0, 5)
        while not self.stop_riders.is_set():
            rd["lat"] += self.rng.uniform(-0.0004, 0.0004)
            rd["lng"] += self.rng.uniform(-0.0004, 0.0004)
            await self.call(
                "ping",
                "POST",
                f"/api/riders/{rd['id']}/location",
                rd["token"],
                scheduled,
                json={"lat": rd["lat"], "lng": rd["lng"]},
            )
            scheduled += 5.0

    async def rider_offer_loop(self, rd: dict) -> None:
        seen: set[str] = set()
        scheduled = now() + self.rng.uniform(0, 3)
        while not self.stop_accepting.is_set():
            r = await self.call(
                "offers_poll", "GET", f"/api/riders/{rd['id']}/offers", rd["token"], scheduled
            )
            scheduled += 3.0
            if r is None or r.status_code != 200:
                continue
            for offer in r.json()["offers"]:
                if self.stop_accepting.is_set():
                    return  # boundary reached while polling: answer nothing more
                if offer["offer_id"] in seen or offer["status"] != "PENDING":
                    continue
                seen.add(offer["offer_id"])
                roll = self.rng.random()
                base = f"/api/riders/{rd['id']}/offers/{offer['offer_id']}"
                if roll < 0.80:
                    a = await self.call("offer_accept", "POST", f"{base}/accept", rd["token"])
                    if a is not None and a.status_code == 200:
                        # Even if the boundary was set while this accept was in flight, the server has
                        # assigned the order, so it MUST be delivered: the delivery is registered here, with
                        # no await in between, and the drain waits for it.
                        self.register_delivery(rd, offer["order_id"])
                elif roll < 0.95:
                    await self.call(
                        "offer_reject", "POST", f"{base}/reject", rd["token"], json={"reason": "busy"}
                    )
                # else: ignored on purpose -> the real 30 s timeout and re-dispatch

    def register_delivery(self, rd: dict, oid: str) -> None:
        """The ONLY way a delivery starts. Refused with a real exception (not an assert, which `python -O`
        would remove) once the list is frozen; by construction that happens only after every offer loop
        has ended, so this is a guard against a future mistake, not an expected path."""
        if self.deliveries_frozen:
            raise QuiescenceError(f"delivery for order {oid} attempted after the quiescence boundary")
        self.delivery_orders.add(oid)
        self.deliveries.append(asyncio.create_task(self.deliver(rd, oid)))

    async def deliver(self, rd: dict, oid: str) -> None:
        t = now()
        await self.call(
            "status_picked_up",
            "POST",
            f"/api/orders/{oid}/status",
            rd["token"],
            t + self.rng.uniform(2, 5),
            json={"status": "PICKED_UP"},
        )
        t = now()
        await self.call(
            "status_delivered",
            "POST",
            f"/api/orders/{oid}/status",
            rd["token"],
            t + self.rng.uniform(5, 15),
            json={"status": "DELIVERED"},
        )


# ---------- measurements ----------
async def sample_resources(stop: asyncio.Event, procs: dict, out: list, cpu: CpuMeter) -> None:
    conn = await asyncpg.connect(LOAD_DSN)
    last: dict[str, tuple[float, float]] = {}
    try:
        while not stop.is_set():
            t = now()
            row = {"t": round(t, 3), "generator_cpu": round(cpu.read(), 3)}
            for name, pid in procs.items():
                pids = [pid, *descendants(pid)]
                cpu_s, rss = proc_cpu_rss(pids)
                prev = last.get(name)
                row[f"{name}_cpu"] = round((cpu_s - prev[0]) / (t - prev[1]), 3) if prev else None
                row[f"{name}_rss_mb"] = round(rss / 2**20, 1)
                last[name] = (cpu_s, t)
            db = await conn.fetchrow(
                "SELECT d.numbackends AS conns, d.xact_commit AS commits, d.deadlocks, "
                "(SELECT count(*) FROM pg_locks WHERE NOT granted) AS lock_waits, "
                "(SELECT count(*) FROM jobs WHERE status = 'queued' "
                "AND run_at <= clock_timestamp()) AS due_jobs, "
                "(SELECT count(*) FROM jobs WHERE status = 'running') AS running_jobs, "
                "(SELECT count(*) FROM jobs WHERE status = 'dead') AS dead_jobs "
                "FROM pg_stat_database d WHERE d.datname = current_database()"
            )
            row.update(dict(db))
            try:
                stats = await asyncio.to_thread(
                    subprocess.run,
                    ["docker", "stats", "--no-stream", "--format", "{{.Name}};{{.CPUPerc}};{{.MemUsage}}"],  # noqa: S607
                    capture_output=True,
                    text=True,
                    timeout=20,
                )
                lines = stats.stdout.splitlines()
            except (OSError, subprocess.TimeoutExpired):
                lines = []  # no docker here: container figures are simply absent from the sample
            for line in lines:
                name, cpu_pct, mem = (line.split(";") + ["", "", ""])[:3]
                for svc in ("postgres", "redis"):
                    if svc in name:
                        row[f"{svc}_cpu_pct"] = cpu_pct
                        row[f"{svc}_mem"] = mem.split("/")[0].strip()
            out.append(row)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), 5)
    finally:
        await conn.close()


async def audit(client: httpx.AsyncClient, admin: str) -> dict:
    t = now()
    r = await client.get("/api/admin/audit", headers={"Authorization": f"Bearer {admin}"}, timeout=120)
    r.raise_for_status()
    body = r.json()
    return {
        "at": t,
        "seconds": round(now() - t, 2),
        "ok": body["ok"],
        "totals": body["totals"],
        "jobs": body["jobs"],
        "violations": {k: v["violations"] for k, v in body["checks"].items()},
    }


def task_failures(groups: dict[str, list[asyncio.Task]]) -> dict[str, dict]:
    """Exceptions raised inside workload tasks, which gather(return_exceptions=True) would otherwise hide.
    Cancellation (how the runner stops tasks) is not a failure; anything else is, and fails correctness."""
    out: dict[str, dict] = {}
    for name, group in groups.items():
        errors = [
            x.exception() for x in group if x.done() and not x.cancelled() and x.exception() is not None
        ]
        if errors:
            out[name] = {
                "count": len(errors),
                "kinds": dict(Counter(type(e).__name__ for e in errors)),
                "examples": [repr(e)[:300] for e in errors[:3]],
            }
    return out


async def reconcile(order_ids: list[str], with_delivery: set[str]) -> dict:
    """What the client side cannot see: assigned-but-undelivered orders and PENDING offers, from Postgres."""
    conn = await asyncpg.connect(LOAD_DSN)
    try:
        assigned = await conn.fetch(
            "SELECT id::text, status FROM orders WHERE id = ANY($1::uuid[]) AND rider_id IS NOT NULL "
            "AND status NOT IN ('DELIVERED', 'CANCELLED')",
            order_ids,
        )
        pending = await conn.fetchval(
            "SELECT count(*) FROM dispatch_offers WHERE order_id = ANY($1::uuid[]) AND status = 'PENDING'",
            order_ids,
        )
    finally:
        await conn.close()
    orphans = sorted(r["id"] for r in assigned if r["id"] not in with_delivery)
    return {
        # Every assigned order still open after the drain: wrong whether or not it had a delivery task
        # (a task can exist and still have failed).
        "assigned_still_open_count": len(assigned),
        "assigned_without_delivery_task": orphans[:20],
        "assigned_without_delivery_task_count": len(orphans),
        "pending_offers_after_boundary": pending,
    }


async def server_side(order_ids: list[str], window: tuple[float, float]) -> dict:
    conn = await asyncpg.connect(LOAD_DSN)
    try:
        rows = await conn.fetch(
            """
            SELECT o.id::text, o.status, extract(epoch FROM o.created_at) AS created,
                   extract(epoch FROM o.delivered_at) AS delivered,
                   (SELECT extract(epoch FROM min(e.created_at)) FROM order_events e
                     WHERE e.order_id = o.id AND e.type = 'STATUS_CHANGED'
                       AND e.payload->>'to' = 'READY') AS ready,
                   (SELECT extract(epoch FROM min(e.created_at)) FROM order_events e
                     WHERE e.order_id = o.id AND e.type = 'OFFER_CREATED') AS first_offer,
                   (SELECT extract(epoch FROM min(e.created_at)) FROM order_events e
                     WHERE e.order_id = o.id AND e.type = 'RIDER_ASSIGNED') AS assigned,
                   (SELECT count(*) FROM order_events e
                     WHERE e.order_id = o.id AND e.type = 'OFFER_CREATED') AS offers
            FROM orders o WHERE o.id = ANY($1::uuid[])
            """,
            order_ids,
        )
        counters = await conn.fetchrow(
            "SELECT coalesce(sum(reserved), 0) AS reserved, coalesce(sum(active_load), 0) AS active_load, "
            "(SELECT count(*) FROM jobs WHERE status = 'dead') AS dead_jobs FROM riders"
        )
    finally:
        await conn.close()
    start, end = window
    in_window = [r for r in rows if r["ready"] is not None and start <= float(r["ready"]) < end]
    to_offer = sorted(float(r["first_offer"]) - float(r["ready"]) for r in in_window if r["first_offer"])
    to_assign = sorted(float(r["assigned"]) - float(r["ready"]) for r in in_window if r["assigned"])
    e2e = sorted(
        float(r["delivered"]) - float(r["created"])
        for r in rows
        if r["delivered"] and start <= float(r["created"]) < end
    )
    statuses: dict[str, int] = {}
    for r in rows:
        statuses[r["status"]] = statuses.get(r["status"], 0) + 1

    def pct(xs: list[float]) -> dict:
        return {
            "n": len(xs),
            "p50_s": round(percentile(xs, 50), 2),
            "p95_s": round(percentile(xs, 95), 2),
            "p99_s": round(percentile(xs, 99), 2),
        }

    return {
        "ready_to_first_offer": pct(to_offer),
        "ready_to_assigned": pct(to_assign),
        "placed_to_delivered": pct(e2e),
        "ready_orders_in_window_without_offer": sum(1 for r in in_window if not r["first_offer"]),
        "final_statuses": statuses,
        "unfinished": [
            {"id": r["id"], "status": r["status"], "offers": r["offers"]}
            for r in rows
            if r["status"] not in TERMINAL
        ],
        "rider_counters_after_drain": dict(counters),
    }


def queue_growing(samples: list[dict], window: tuple[float, float]) -> dict:
    due = [s["due_jobs"] for s in samples if window[0] <= s["t"] < window[1]]
    if len(due) < 6:
        return {"growing": None, "note": "too few samples"}
    third = len(due) // 3
    first, last = sorted(due[:third]), sorted(due[-third:])
    m1, m2 = first[len(first) // 2], last[len(last) // 2]
    # Growing = the backlog of DUE jobs in the last third is clearly above the first third.
    return {
        "growing": m2 > m1 + max(5, m1 * 0.5),
        "median_due_first_third": m1,
        "median_due_last_third": m2,
        "max_due": max(due),
    }


# ---------- report ----------
def verdict(summary: dict) -> dict:
    corr, perf = [], []
    if not summary["audit_before"]["ok"]:
        corr.append("audit failed after seeding")
    if not summary["drain"].get("quiescent", False):
        corr.append(
            f"quiescence failed ({summary['drain'].get('offer_loops_not_stopped')} offer loops did not "
            "stop): the final audit is NOT authoritative"
        )
    if summary["drain"].get("task_failures"):
        corr.append(f"workload tasks raised exceptions: {summary['drain']['task_failures']}")
    if summary["drain"].get("assigned_still_open_count"):
        corr.append(
            f"{summary['drain']['assigned_still_open_count']} assigned orders still open after the drain"
        )
    if summary["drain"].get("assigned_without_delivery_task_count"):
        corr.append(
            f"{summary['drain']['assigned_without_delivery_task_count']} orders assigned in PostgreSQL "
            "but never delivered by the client"
        )
    if summary["drain"].get("pending_offers_after_boundary"):
        corr.append(
            f"{summary['drain']['pending_offers_after_boundary']} offers still PENDING after the drain"
        )
    if not summary["audit_after"]["ok"]:
        corr.append("audit failed after the run")
    if summary["audit_mid"] and not summary["audit_mid"]["ok"]:
        corr.append("audit failed mid-run")
    ss = summary["server_side"]
    if ss["rider_counters_after_drain"]["dead_jobs"]:
        corr.append(f"{ss['rider_counters_after_drain']['dead_jobs']} dead jobs")
    if ss["unfinished"]:
        corr.append(f"{len(ss['unfinished'])} orders not finished after the drain")
    elif ss["rider_counters_after_drain"]["reserved"] or ss["rider_counters_after_drain"]["active_load"]:
        corr.append("rider counters not back to 0 after every order finished")
    if ss["ready_orders_in_window_without_offer"]:
        corr.append(f"{ss['ready_orders_in_window_without_offer']} READY orders never got an offer")
    if summary["unexpected_conflicts"]:
        corr.append(f"unexpected 409 conflicts (possible concurrency bug): {summary['unexpected_conflicts']}")
    d_ = summary["drain"]
    if d_.get("deliveries_unfinished") or d_.get("flows_unfinished") or d_.get("offer_loops_not_stopped"):
        corr.append(f"work still running when the drain ended: {summary['drain']}")
    client_errors = sum(v["client_errors"] for v in summary["endpoints"].values())
    if client_errors:
        corr.append(f"{client_errors} unexpected 4xx answers (generator bug or real problem): run invalid")
    total = sum(v["requests"] for v in summary["endpoints"].values())
    unexpected = sum(v["unexpected"] for v in summary["endpoints"].values())
    rate = unexpected / total if total else 0
    if rate >= TARGETS["unexpected_rate"]:
        perf.append(f"unexpected error rate {rate:.4%} >= {TARGETS['unexpected_rate']:.1%}")
    for label in KEY_LABELS:
        e = summary["endpoints"].get(label)
        if e and (e["p95_ms"] > TARGETS["p95_ms"] or e["p99_ms"] > TARGETS["p99_ms"]):
            perf.append(f"{label}: p95 {e['p95_ms']} ms / p99 {e['p99_ms']} ms")
    d = ss["ready_to_first_offer"]
    if d["n"] and d["p95_s"] > TARGETS["dispatch_p95_s"]:
        perf.append(f"dispatch READY->first offer p95 {d['p95_s']} s")
    if summary["queue"].get("growing"):
        perf.append("job queue backlog kept growing")
    if summary["orders_in_window"] < 0.99 * summary["orders_scheduled_in_window"]:
        perf.append("fewer than 99% of the scheduled orders were accepted by the API")
    validity = []
    if summary["generator_cpu_max"] > TARGETS["generator_cpu_max"]:
        validity.append(f"load generator CPU reached {summary['generator_cpu_max']:.0%} of a core")
    for k, v in summary.get("fleet_generator_cpu_max", {}).items():
        if v > TARGETS["generator_cpu_max"]:
            validity.append(f"{k} generator CPU reached {v:.0%} of a core")
    return {
        "correctness": "PASS" if not corr else "FAIL",
        "correctness_problems": corr,
        "performance": "PASS" if not perf else "FAIL",
        "performance_problems": perf,
        "valid": not validity,
        "validity_problems": validity,
        "success": not corr and not perf and not validity,
    }


def markdown(meta: dict, s: dict) -> str:
    v = s["verdict"]
    changed = f" (application files changed: {meta['changed_files']})" if meta["changed_files"] else ""
    lines = [
        f"# Load test {meta['run_id']} — {meta['label']}",
        "",
        f"- Commit `{meta['commit']}`{changed} · started {meta['started_utc']} UTC",
        f"- Machine: {meta['machine']['cpu_model']}, {meta['machine']['logical_cpus']} logical CPUs, "
        f"{(meta['machine']['mem_total_kb'] or 0) // 1024} MB RAM; Docker: {meta['machine']['docker']}",
        f"- Processes: {meta['config']['api_processes']} API (uvicorn, no reload), "
        f"{meta['config']['workers']} workers; DB pool {meta['config']['db_pool']} per process",
        f"- Workload: {meta['config']['orders_per_sec']} orders/s offered (Poisson), "
        f"{meta['config']['warmup']} s warm-up + {meta['config']['duration']} s measured; "
        f"fleet {meta['config']['fleet']} riders (ping 5 s, poll offers 3 s; accept 80% / reject 15% / "
        f"ignore 5%); ping-only fleet {meta['config']['ping_riders']}; "
        f"history {meta['config']['history']} orders",
        "",
        f"## Verdict: correctness **{v['correctness']}** · performance **{v['performance']}** · "
        f"valid **{'yes' if v['valid'] else 'NO'}**",
        "",
    ]
    for title, key in (
        ("Correctness problems", "correctness_problems"),
        ("Performance problems", "performance_problems"),
        ("Validity problems", "validity_problems"),
    ):
        if v[key]:
            lines += [f"**{title}:**", *[f"- {p}" for p in v[key]], ""]
    lines += [
        f"Orders: offered {s['offered_orders_per_sec']}/s (Poisson; "
        f"{s['orders_scheduled_in_window']} arrivals scheduled in the window), "
        f"{s['orders_in_window']} placed = {s['achieved_orders_per_sec']}/s achieved "
        f"(equivalent to "
        f"{round(s['achieved_orders_per_sec'] * 86400):,} orders/day at this sustained rate).",
        "",
        "## Endpoints (measured window; latency from the scheduled send time)",
        "",
        "| endpoint | requests | rate/s | p50 ms | p95 ms | p99 ms | max ms | unexpected | expected 409 "
        "| 4xx |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for label, e in s["endpoints"].items():
        lines.append(
            f"| {label} | {e['requests']} | {e['rate_per_s']} | {e['p50_ms']} | {e['p95_ms']} | "
            f"{e['p99_ms']} | {e['max_ms']} | {e['unexpected']} | {e['expected_business']} | "
            f"{e['client_errors']} |"
        )
    ss = s["server_side"]
    lines += [
        "",
        "## Dispatch and orders (server timestamps)",
        "",
        "| measure | n | p50 s | p95 s | p99 s |",
        "|---|---|---|---|---|",
        *[
            f"| {k} | {ss[k]['n']} | {ss[k]['p50_s']} | {ss[k]['p95_s']} | {ss[k]['p99_s']} |"
            for k in ("ready_to_first_offer", "ready_to_assigned", "placed_to_delivered")
        ],
        "",
        f"Final statuses: {ss['final_statuses']} · unfinished after drain: {len(ss['unfinished'])} · "
        f"rider counters after drain: {ss['rider_counters_after_drain']}",
        f"Drain: {s['drain']} · unexpected 409s: {s['unexpected_conflicts'] or 'none'}",
        "",
        "## Audits",
        "",
        *[
            f"- {name}: ok={a['ok']}, took {a['seconds']} s, violations={a['violations']}"
            for name, a in (
                ("after seed", s["audit_before"]),
                ("mid-run", s["audit_mid"]),
                (
                    "after drain"
                    + (
                        ""
                        if s["audit_after"].get("authoritative")
                        else " (NOT authoritative: quiescence failed)"
                    ),
                    s["audit_after"],
                ),
            )
            if a
        ],
        "",
        "## Resources and queue",
        "",
        f"- Job queue: {s['queue']}",
        f"- Peak resources: {s['resource_peaks']}",
        f"- Load generator CPU (share of one core): max {s['generator_cpu_max']:.0%}; "
        f"ping-only fleet process: {s.get('fleet_generator_cpu_max')}",
        f"- SSE: {s['sse']}",
        "",
        "## What this run does NOT show",
        "",
        "- Production capacity: this ran on the machine above, not on the Azure VM.",
        "- Real traffic shape: the arrival rate is a chosen tier; the 15% busiest-hour share is an "
        "assumption.",
        "- Network latency: client and server share one machine (localhost).",
        "- A full day of operation: one tier of the stated duration, not a 24 h soak.",
    ]
    return "\n".join(lines) + "\n"


# ---------- main ----------
async def main(args) -> int:
    refuse_production_environment()
    require_shared_monotonic()
    base = f"http://127.0.0.1:{args.port}"
    for check in (
        lambda: require_local(base, "the load-test API"),
        lambda: require_load_database(LOAD_DSN),
        lambda: require_load_redis(LOAD_REDIS),
    ):
        check()
    if not port_is_free(args.port):  # never measure (or audit) a service this run did not start
        print(f"port {args.port} is already in use: stop that service or pass --port", flush=True)
        return 2
    run_id = f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{secrets.token_hex(3)}"
    out = ROOT / "docs" / "loadtest" / run_id
    out.mkdir(parents=True)
    meta = {
        "run_id": run_id,
        "clock_anchor": {"epoch0": CLOCK.epoch0, "mono0": CLOCK.mono0},  # shared with Scenario B
        "label": args.label,
        "started_utc": f"{datetime.now(UTC):%Y-%m-%d %H:%M:%S}",
        "commit": git("rev-parse", "--short", "HEAD"),
        "changed_files": [  # application changes only: the uncommitted load-test files do not count
            ln
            for ln in git("status", "--porcelain").splitlines()
            if not ln[3:].startswith(("loadtest/", "docs/loadtest"))
        ],
        "machine": machine_info(),
        "config": {
            "orders_per_sec": args.orders_per_sec,
            "duration": args.duration,
            "warmup": args.warmup,
            "drain_max": args.drain_max,
            "fleet": args.fleet,
            "ping_riders": args.ping_riders,
            "restaurants": args.restaurants,
            "customers": args.customers,
            "history": args.history,
            "api_processes": args.api_processes,
            "workers": args.workers,
            "db_pool": "app default (10 + 5 overflow)",
            "worker_concurrency": "app default (4)",
            "seed": args.seed,
            "targets": TARGETS,
        },
    }
    print(f"run {run_id} -> {out}", flush=True)

    await reset_database()
    env = app_env(args)
    subprocess.run([str(VENV / "alembic"), "upgrade", "head"], cwd=ROOT, env=env, check=True)  # noqa: S603
    procs: dict[str, subprocess.Popen] = {}  # registered one by one, as each process is created
    rec, samples = Recorder(), []
    tasks: list[asyncio.Task] = []  # every background task; cancelled and awaited in `finally`
    stop_sampling = asyncio.Event()
    world = None
    try:
        procs["api"] = start(
            [
                str(VENV / "uvicorn"),
                "app.main:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(args.port),
                "--workers",
                str(args.api_processes),
            ],
            env,
            out / "api.log",
        )
        for i in range(args.workers):
            procs[f"worker{i + 1}"] = start(
                [str(VENV / "python"), "-m", "app.jobs"], env, out / f"worker{i + 1}.log"
            )
        limits = httpx.Limits(max_connections=400, max_keepalive_connections=400)
        async with httpx.AsyncClient(base_url=base, timeout=10, limits=limits) as client:
            for _ in range(60):
                if procs["api"].poll() is not None:
                    raise RuntimeError("the load-test API exited during start-up; see api.log")
                with contextlib.suppress(httpx.HTTPError):
                    if (await client.get("/health/live")).status_code == 200:
                        break
                await asyncio.sleep(1)
            else:
                raise RuntimeError("the load-test API did not start; see api.log")
            # Is it OUR server answering? The listener on the port must belong to the process we started.
            ours = {procs["api"].pid, *descendants(procs["api"].pid)}
            owners = listening_pids(args.port)
            if procs["api"].poll() is not None or not owners or not owners <= ours:
                raise RuntimeError(f"port {args.port} is served by pids {owners}, not this run's API {ours}")
            for name, p in procs.items():
                if p.poll() is not None:
                    raise RuntimeError(f"{name} exited during start-up; see its log")
            meta["api_listener_pids"] = sorted(owners)
            admin = (
                subprocess.run(  # noqa: S603 - fixed command, our own venv
                    [str(VENV / "python"), "-m", "app.auth.cli", "admin"],
                    cwd=ROOT,
                    env=env,  # noqa: S603
                    capture_output=True,
                    text=True,
                    check=True,
                )
                .stdout.strip()
                .splitlines()[-1]
            )
            world = World(args, client, rec)
            drain: dict = {}

            async def actors(kind: str, n: int, chunk: int, near: tuple[float, float]) -> list[dict]:
                got: list[dict] = []
                while len(got) < n:
                    k = min(chunk, n - len(got))
                    r = await client.post(
                        "/api/eval/actors",
                        json={kind: k, "near": {"lat": near[0], "lng": near[1]}},
                        timeout=120,
                    )
                    r.raise_for_status()
                    got += r.json()[kind]
                return got

            world.restaurants = await actors("restaurants", args.restaurants, 500, BENGALURU)
            world.customers = await actors("customers", args.customers, 2000, BENGALURU)
            world.fleet = await actors("riders", args.fleet, 1000, BENGALURU)
            ping_fleet = (
                await actors("riders", args.ping_riders, 1000, (28.6139, 77.2090)) if args.ping_riders else []
            )
            for rd in world.fleet:
                rd["lat"] = BENGALURU[0] + world.rng.uniform(-0.03, 0.03)
                rd["lng"] = BENGALURU[1] + world.rng.uniform(-0.03, 0.03)
            print("seeding history ...", flush=True)
            meta["seed_counts"] = await seed_history(
                LOAD_DSN,
                [uuid.UUID(r["id"]) for r in world.restaurants],
                [uuid.UUID(c["id"]) for c in world.customers],
                [uuid.UUID(r["id"]) for r in world.fleet],
                args.history,
            )
            audit_before = await audit(client, admin)
            if not audit_before["ok"]:
                json.dump(
                    {"meta": meta, "audit_before": audit_before}, open(out / "summary.json", "w"), indent=2
                )
                print("audit failed after seeding: fix the seed before measuring anything", flush=True)
                return 2

            t0 = now() + 3
            window = (t0 + args.warmup, t0 + args.warmup + args.duration)
            cpu = CpuMeter()
            sampler = asyncio.create_task(
                sample_resources(stop_sampling, {k: p.pid for k, p in procs.items()}, samples, cpu)
            )
            tasks.append(sampler)
            if ping_fleet:
                (out / "ping_fleet.json").write_text(
                    json.dumps([{"id": r["id"], "token": r["token"]} for r in ping_fleet])
                )
                # Runs through warm-up AND the measured window (so the fleet is already at full rate when
                # measuring starts); its latency, rate and CPU are reported for the measured window only.
                procs["ping_fleet"] = start(  # in `procs`, so `finally` stops it whatever happens
                    [
                        str(VENV / "python"),
                        "-m",
                        "loadtest.pings",
                        base,
                        str(out / "ping_fleet.json"),
                        repr(CLOCK.epoch0),  # the runner's own anchor: one epoch<->monotonic mapping
                        repr(CLOCK.mono0),
                        str(t0),
                        str(window[0]),
                        str(window[1]),
                        str(out / "ping_fleet.csv"),
                    ],
                    None,
                    out / "ping_fleet.log",
                )
            ping_loops = [asyncio.create_task(world.rider_ping_loop(rd)) for rd in world.fleet]
            offer_loops = [asyncio.create_task(world.rider_offer_loop(rd)) for rd in world.fleet]
            rider_tasks = ping_loops + offer_loops
            tasks += rider_tasks

            flows: list[asyncio.Task] = []

            async def mid_audit() -> dict:
                await asyncio.sleep(max(0.0, window[0] + args.duration / 2 - now()))
                return await audit(client, admin)  # recorded with its time; never an endpoint's latency

            mid_task = asyncio.create_task(mid_audit())  # its own task: it never delays order arrivals
            tasks.append(mid_task)
            print(f"running: warm-up {args.warmup} s, measured {args.duration} s", flush=True)
            t = t0
            while t < window[1]:  # open loop: arrivals follow the schedule whatever the server does
                if (delay := t - now()) > 0:
                    await asyncio.sleep(delay)
                world.arrivals.append(t)
                flows.append(task := asyncio.create_task(world.order_flow(t)))
                tasks.append(task)
                t += world.rng.expovariate(args.orders_per_sec)
            print("draining in-flight orders ...", flush=True)
            drain_deadline = CLOCK.mono() + args.drain_max

            async def wait_until_done(group: list[asyncio.Task]) -> None:
                while (pending := [x for x in group if not x.done()]) and CLOCK.mono() < drain_deadline:
                    await asyncio.wait(pending, timeout=min(5.0, drain_deadline - CLOCK.mono()))

            # Phase 1 - riders fully active: they keep answering offers, so no READY order is stranded,
            # until every order flow has ended (each order DELIVERED or CANCELLED) and every delivery
            # started so far is done. When every order is finished there is no PENDING offer left.
            while CLOCK.mono() < drain_deadline:
                await wait_until_done(flows + world.deliveries)
                if all(x.done() for x in flows + world.deliveries):
                    break  # re-checked: a delivery added during the wait is waited for in the next pass
            # Phase 2 - the quiescence boundary.
            # (a) No new acceptance: offer loops finish their current step and return by themselves (an
            #     accept already in flight still registers its delivery).
            world.stop_accepting.set()
            _, stuck = await asyncio.wait(offer_loops, timeout=30)  # one poll + one accept, at most
            # (b) A loop that did not return in time is cancelled AND awaited, so it can never resume and
            #     register a delivery later. Its in-flight accept may still have succeeded on the server:
            #     that is what the reconciliation below looks for, and the run is failed either way.
            for x in stuck:
                x.cancel()
            await asyncio.gather(*stuck, return_exceptions=True)
            if not all(x.done() for x in offer_loops):
                raise QuiescenceError("an offer loop is still running after cancellation")
            # (c) Freeze: from here register_delivery() raises, and no offer loop exists to call it.
            world.deliveries_frozen = True
            frozen = len(world.deliveries)
            # Phase 3 - deliveries already started finish within the remaining drain time.
            await wait_until_done(world.deliveries)
            if len(world.deliveries) != frozen:
                raise QuiescenceError("the delivery list changed after it was frozen")
            # Phase 3b - reconcile with PostgreSQL (always; it must find nothing): an order assigned to
            # a rider but never given a delivery task (e.g. an accept whose client timed out), and any
            # offer still PENDING.
            recon = await reconcile(list(world.orders), world.delivery_orders)
            drain = {
                "seconds": round(now() - window[1], 1),
                "flows_unfinished": sum(1 for x in flows if not x.done()),
                "deliveries_started": frozen,
                "deliveries_unfinished": sum(1 for x in world.deliveries if not x.done()),
                "offer_loops_not_stopped": len(stuck),
                "quiescent": not stuck,
                **recon,
            }
            # Phase 4 - stop the rest (pings, order watchers); only then the mid-run result and the audit.
            world.stop_riders.set()
            for task in tasks + world.deliveries:
                if task is not sampler and task is not mid_task:
                    task.cancel()
            await asyncio.gather(*rider_tasks, *flows, *world.deliveries, return_exceptions=True)
            # Every task has ended; now surface what each one raised (gather above only collected it).
            drain["task_failures"] = task_failures(
                {
                    "offer_loops": offer_loops,
                    "ping_loops": ping_loops,
                    "order_flows": flows,
                    "deliveries": world.deliveries,
                }
            )
            for name, f in drain["task_failures"].items():
                print(f"WARNING: {f['count']} {name} task(s) raised: {f['examples']}", flush=True)
            mid = await mid_task  # an exception in the mid-run audit propagates and fails the run
            if "ping_fleet" in procs:
                procs["ping_fleet"].wait(timeout=120)  # it stops by itself at the window end
                if procs["ping_fleet"].returncode != 0:
                    raise RuntimeError("the Scenario B ping process failed; see ping_fleet.log")
            stop_sampling.set()
            await sampler
            audit_after = await audit(client, admin)
            # The final audit is authoritative only if the boundary held. It still runs otherwise, as
            # evidence, but it is labelled and the verdict fails correctness on its own.
            audit_after["authoritative"] = drain["quiescent"]
            server = await server_side(list(world.orders), window)
    finally:
        # Whatever happened above: stop every background task and every child process this run started.
        stop_sampling.set()
        if world is not None:
            world.stop_accepting.set()
            world.stop_riders.set()
        leftovers = [x for x in tasks + (world.deliveries if world else []) if not x.done()]
        for x in leftovers:
            x.cancel()
        await asyncio.gather(*leftovers, return_exceptions=True)
        stop(list(procs.values()))
        if owners := listening_pids(args.port):
            print(f"WARNING: something still listens on port {args.port}: pids {owners}", flush=True)

    rows = list(rec.rows)
    fleet_cpu = {}
    if ping_fleet and (out / "ping_fleet.csv").exists():
        for r in csv.reader(open(out / "ping_fleet.csv")):
            status = int(r[5]) if r[5].isdigit() else r[5]
            rows.append((r[0], float(r[1]), float(r[2]), float(r[3]), float(r[4]), status, r[6]))
        fleet_samples = json.load(open(out / "ping_fleet.csv.cpu.json"))["cpu_share_samples"]
        fleet_cpu = {  # measured window only, like every other figure
            "ping_fleet": max([v for t_, v in fleet_samples if window[0] <= t_ < window[1]] or [0])
        }
    endpoints = summarize(rows, window)
    placed = sum(1 for o in world.orders.values() if window[0] <= o["scheduled"] < window[1])
    arrived = sum(1 for a in world.arrivals if window[0] <= a < window[1])
    steady = [s for s in samples if window[0] <= s["t"] < window[1]]

    def peak(key: str):
        vals = [s[key] for s in steady if isinstance(s.get(key), int | float)]
        return max(vals) if vals else None

    summary = {
        "offered_orders_per_sec": args.orders_per_sec,
        "scheduled_orders_per_sec": round(arrived / args.duration, 3),  # Poisson: varies around the offer
        "achieved_orders_per_sec": round(placed / args.duration, 3),
        "orders_scheduled_in_window": arrived,
        "orders_in_window": placed,
        "endpoints": endpoints,
        "unexpected_total": sum(
            1 for r in rows if window[0] <= r[1] < window[1] and classify(r[0], r[5], r[6]) == UNEXPECTED
        ),
        "unexpected_conflicts": dict(
            Counter(
                f"{r[0]} 409 {r[6] or '(no code)'}"
                for r in rows
                if window[0] <= r[1] < window[1] and r[5] == 409 and classify(r[0], r[5], r[6]) == UNEXPECTED
            )
        ),
        "server_side": server,
        "audit_before": audit_before,
        "audit_mid": mid,
        "audit_after": audit_after,
        "queue": queue_growing(samples, window),
        "resource_peaks": {
            k: peak(k)
            for k in (
                "api_cpu",
                "api_rss_mb",
                "worker1_cpu",
                "worker2_cpu",
                "conns",
                "lock_waits",
                "due_jobs",
                "running_jobs",
                "deadlocks",
            )
        },
        "generator_cpu_max": max([s["generator_cpu"] for s in steady] or [0]),
        "fleet_generator_cpu_max": fleet_cpu,
        "sse": world.sse,
        "drain": drain,
        "window_epoch": window,
    }
    summary["verdict"] = verdict(summary)
    (out / "meta.json").write_text(json.dumps(meta, indent=2, default=str))
    (out / "summary.json").write_text(json.dumps(summary, indent=2, default=str))
    (out / "summary.md").write_text(markdown(meta, summary))
    with gzip.open(out / "requests.csv.gz", "wt", newline="") as f:
        csv.writer(f).writerows([ROW_HEADER, *rows])
    if samples:
        with open(out / "resources.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=sorted({k for s in samples for k in s}))
            w.writeheader()
            w.writerows(samples)
    print((out / "summary.md").read_text(), flush=True)
    return 0 if summary["verdict"]["success"] else 1


def parse() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--orders-per-sec", type=float, required=True)
    p.add_argument("--duration", type=int, default=600, help="measured seconds (after warm-up)")
    p.add_argument("--warmup", type=int, default=60)
    p.add_argument("--drain-max", type=int, default=180, help="max seconds to let in-flight orders finish")
    p.add_argument("--fleet", type=int, default=300, help="Scenario A riders (ping + poll offers)")
    p.add_argument(
        "--ping-riders", type=int, default=0, help="Scenario B ping-only riders (separate process)"
    )
    p.add_argument("--restaurants", type=int, default=200)
    p.add_argument("--customers", type=int, default=5000)
    p.add_argument("--history", type=int, default=50000, help="completed orders seeded before the run")
    p.add_argument("--api-processes", type=int, default=2)
    p.add_argument("--workers", type=int, default=2)
    p.add_argument("--port", type=int, default=8100)
    p.add_argument("--seed", type=int, default=20261226, help="random seed (workload choices)")
    p.add_argument("--label", default="run")
    return p.parse_args()


async def guarded(args: argparse.Namespace) -> int:
    """Ctrl+C (SIGINT), `kill` (SIGTERM) or a closed terminal (SIGHUP) all cancel the run the same way, so
    main()'s `finally` always stops the API, the workers and the ping process."""
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        loop.add_signal_handler(sig, task.cancel)
    try:
        return await main(args)
    except asyncio.CancelledError:
        print("run interrupted: every process it started has been stopped", flush=True)
        return 130


if __name__ == "__main__":
    sys.exit(asyncio.run(guarded(parse())))
