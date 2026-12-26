# ruff: noqa: ASYNC220, ASYNC221, ASYNC230, S311, SIM115
# Load-test tool, not application code: files and subprocesses are opened during setup/teardown or for
# tiny /proc reads every 5 s (never inside a measured request); `random` drives a synthetic workload,
# not security.
"""Scenario B: a realistic fleet that ONLY sends location pings (every 5 s per rider), in its own process.

These riders are created around Delhi, far outside every Scenario A restaurant's dispatch radius (8 km), so
dispatch never offers them an order: Scenario B measures location-update throughput only. They do NOT poll
GET /offers (that would be another ~1,000 requests/s for 3,000 riders and is deliberately out of scope).

Usage (started by loadtest.run):
    python -m loadtest.pings <base_url> <riders.json> <epoch0> <mono0> \
        <start> <window_start> <window_end> <out.csv>

<epoch0> <mono0> is the runner's clock anchor: this process uses the same epoch<->monotonic mapping.

It pings from <start> (the beginning of warm-up) to <window_end>, so it is at full rate when measuring
begins. Every row and CPU sample carries its time, and loadtest.run keeps only the measured window
[<window_start>, <window_end>) for latency, rate and CPU validity.
"""

import asyncio
import csv
import json
import random
import sys

import httpx

from loadtest.common import Clock, CpuMeter, require_local, require_shared_monotonic

DELHI = (28.6139, 77.2090)
PERIOD = 5.0


async def rider(
    client: httpx.AsyncClient, clock: Clock, r: dict, start: float, end: float, rows: list
) -> None:
    lat = DELHI[0] + random.uniform(-0.04, 0.04)
    lng = DELHI[1] + random.uniform(-0.04, 0.04)
    scheduled = start + random.uniform(0, PERIOD)  # epoch: the schedule is shared with loadtest.run
    headers = {"Authorization": f"Bearer {r['token']}"}
    url = f"/api/riders/{r['id']}/location"
    while scheduled < end:
        scheduled_mono = clock.to_mono(scheduled)
        if (delay := scheduled_mono - clock.mono()) > 0:
            await asyncio.sleep(delay)
        lat += random.uniform(-0.0005, 0.0005)
        lng += random.uniform(-0.0005, 0.0005)
        started = clock.mono()
        code = ""
        try:
            resp = await client.post(url, json={"lat": lat, "lng": lng}, headers=headers)
            status: int | str = resp.status_code
            if resp.status_code >= 400:
                try:
                    code = str(resp.json()["error"]["code"])
                except (ValueError, KeyError, TypeError):
                    code = ""
        except httpx.TimeoutException:
            status = "timeout"
        except httpx.HTTPError:
            status = "conn_error"
        rows.append(("ping_fleet", scheduled, scheduled_mono, started, clock.mono(), status, code))
        scheduled += PERIOD  # fixed schedule: a slow response does not reduce the offered rate


async def main(
    base: str, riders_file: str, clock: Clock, start: float, window_start: float, end: float, out: str
) -> None:
    require_local(base, "the load-test API")
    require_shared_monotonic()
    riders = json.load(open(riders_file))
    rows: list = []
    cpu = CpuMeter()
    cpu_samples: list[tuple[float, float]] = []  # (epoch, share of one core); filtered to the window later

    async def sample_cpu() -> None:
        while clock.epoch() < end:
            await asyncio.sleep(5)
            cpu_samples.append((clock.epoch(), cpu.read()))

    limits = httpx.Limits(max_connections=300, max_keepalive_connections=300)
    async with httpx.AsyncClient(base_url=base, timeout=10, limits=limits) as client:
        sampler = asyncio.create_task(sample_cpu())
        try:
            await asyncio.gather(*(rider(client, clock, r, start, end, rows) for r in riders))
        finally:
            sampler.cancel()  # and awaited: a clean shutdown, nothing left for asyncio.run to collect
            await asyncio.gather(sampler, return_exceptions=True)
    with open(out, "w", newline="") as f:
        csv.writer(f).writerows(rows)
    json.dump({"cpu_share_samples": cpu_samples, "window": [window_start, end]}, open(out + ".cpu.json", "w"))


if __name__ == "__main__":
    a = sys.argv
    anchor = Clock(epoch0=float(a[3]), mono0=float(a[4]))  # the runner's anchor, never a new one
    asyncio.run(main(a[1], a[2], anchor, float(a[5]), float(a[6]), float(a[7]), a[8]))
