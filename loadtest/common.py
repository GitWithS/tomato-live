"""Shared pieces of the load test: safety guards, request recording and statistics.

Nothing here imports the application. The load test talks to the API over HTTP like any client, and to its
OWN isolated database only for seeding and read-only measurements.
"""

import math
import os
import resource
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from urllib.parse import urlparse

LOAD_DB = "tomato_load"  # the only database this tool will ever create, seed or drop
LOAD_REDIS_DB = 2  # the only Redis database this tool will ever flush
LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}


class SafetyError(RuntimeError):
    pass


def require_local(url: str, what: str) -> None:
    host = urlparse(url).hostname
    if host not in LOCAL_HOSTS:
        raise SafetyError(f"{what} must point at this machine (localhost), got host {host!r}")


def require_load_database(database_url: str) -> None:
    require_local(database_url, "the load-test database")
    name = urlparse(database_url).path.lstrip("/")
    if name != LOAD_DB:
        raise SafetyError(f"the load-test database must be named {LOAD_DB!r}, got {name!r}")


def require_load_redis(redis_url: str) -> None:
    require_local(redis_url, "the load-test Redis")
    path = urlparse(redis_url).path.lstrip("/") or "0"
    if path != str(LOAD_REDIS_DB):
        raise SafetyError(f"the load-test Redis must use database {LOAD_REDIS_DB}, got {path!r}")


def refuse_production_environment() -> None:
    if os.environ.get("APP_ENV", "").lower() == "production":
        raise SafetyError("APP_ENV=production is set in this shell: refusing to run a load test here")


# ---------- recording ----------
OK, EXPECTED, CLIENT_ERROR, UNEXPECTED = "ok", "expected", "client_error", "unexpected"

# The ONLY answers that are correct business outcomes under concurrency, by endpoint AND error code: the
# offer expired between the rider's poll and the rider's answer (the 30 s timeout won). Every other 409 -
# for example OFFER_NOT_PENDING, which this workload never legitimately causes (no rider answers an offer
# twice, and orders are not cancelled once offers exist) - is counted as UNEXPECTED, never hidden.
EXPECTED_OUTCOMES: dict[str, set[tuple[int, str]]] = {
    "offer_accept": {(409, "OFFER_EXPIRED")},
    "offer_reject": {(409, "OFFER_EXPIRED")},
}


def classify(label: str, status: int | str, code: str = "") -> str:
    if isinstance(status, str):  # "timeout" / "conn_error"
        return UNEXPECTED
    if 200 <= status < 300:
        return OK
    if (status, code) in EXPECTED_OUTCOMES.get(label, set()):
        return EXPECTED
    if status == 409:
        return UNEXPECTED  # a conflict nobody expected: possibly a concurrency bug - never "expected"
    if status >= 500:
        return UNEXPECTED
    return CLIENT_ERROR  # a 4xx the workload did not expect: a generator bug or a real problem


class Clock:
    """Two clocks, each used for what it is good at.

    * time.monotonic() measures every DURATION: request latency is finished_mono - scheduled_mono, so an
      NTP step or wall-clock adjustment during a run can never distort p95/p99.
    * Epoch seconds are the shared language BETWEEN processes and with the database: the measured window,
      the Scenario B schedule and resource samples. They are derived from one anchor taken at process start
      (epoch = epoch0 + (monotonic - mono0)), so they advance exactly with the monotonic clock.

    Across processes there must be ONE mapping: loadtest.run creates the anchor and passes (epoch0, mono0)
    to the Scenario B process, which uses it instead of making its own. This relies on time.monotonic()
    being one system-wide clock shared by all processes, which holds on Linux (CLOCK_MONOTONIC); other
    platforms are refused (see require_shared_monotonic).
    """

    def __init__(self, epoch0: float | None = None, mono0: float | None = None) -> None:
        if (epoch0 is None) != (mono0 is None):
            raise ValueError("give both parts of the anchor, or neither")
        if epoch0 is None:
            epoch0, mono0 = time.time(), time.monotonic()
        self.epoch0, self.mono0 = epoch0, mono0

    def mono(self) -> float:
        return time.monotonic()

    def epoch(self) -> float:
        return self.epoch0 + (time.monotonic() - self.mono0)

    def to_mono(self, epoch: float) -> float:
        return self.mono0 + (epoch - self.epoch0)


def require_shared_monotonic() -> None:
    """Passing a monotonic anchor between processes is only meaningful if they share the clock."""
    if not sys.platform.startswith("linux"):
        raise SystemExit("the load test needs Linux (WSL is fine): its processes share one monotonic clock")


# One request row. Window filtering uses scheduled_epoch; latency uses only the three monotonic values.
ROW_HEADER = ("label", "scheduled_epoch", "scheduled_mono", "started_mono", "finished_mono", "status", "code")
Row = tuple[str, float, float, float, float, int | str, str]


@dataclass
class Recorder:
    """Every request as a Row. Latency is measured from the SCHEDULED time, so a slow server cannot hide
    its delay by making the generator send less (no coordinated omission)."""

    rows: list[Row] = field(default_factory=list)

    def add(
        self,
        label: str,
        scheduled_epoch: float,
        scheduled_mono: float,
        started_mono: float,
        finished_mono: float,
        status: int | str,
        code: str = "",
    ) -> None:
        self.rows.append((label, scheduled_epoch, scheduled_mono, started_mono, finished_mono, status, code))


def percentile(sorted_values: list[float], p: float) -> float:
    """Nearest-rank percentile on ALL samples (no averaging of averages)."""
    if not sorted_values:
        return math.nan
    rank = max(1, math.ceil(p / 100 * len(sorted_values)))
    return sorted_values[rank - 1]


def summarize(rows, window: tuple[float, float]) -> dict[str, dict]:
    """Per-label statistics for requests SCHEDULED inside the (epoch) window; latency from monotonic times."""
    start, end = window
    seconds = end - start
    by_label: dict[str, list] = {}
    for label, scheduled_epoch, scheduled_mono, _started, finished_mono, status, code in rows:
        if start <= scheduled_epoch < end:
            key = f"{status} {code}".strip()
            latency = finished_mono - scheduled_mono
            by_label.setdefault(label, []).append((latency, classify(label, status, code), key))
    out = {}
    for label, items in sorted(by_label.items()):
        lat = sorted(x[0] * 1000 for x in items)
        kinds = [x[1] for x in items]
        out[label] = {
            "requests": len(items),
            "rate_per_s": round(len(items) / seconds, 2),
            "p50_ms": round(percentile(lat, 50), 1),
            "p95_ms": round(percentile(lat, 95), 1),
            "p99_ms": round(percentile(lat, 99), 1),
            "max_ms": round(lat[-1], 1),
            "ok": kinds.count(OK),
            "expected_business": kinds.count(EXPECTED),
            "client_errors": kinds.count(CLIENT_ERROR),
            "unexpected": kinds.count(UNEXPECTED),
            "statuses": dict(sorted(Counter(str(x[2]) for x in items).items())),
        }
    return out


class CpuMeter:
    """CPU used by THIS process, as a share of one core, between two readings."""

    def __init__(self) -> None:
        self._t, self._cpu = time.monotonic(), self._now()

    @staticmethod
    def _now() -> float:
        r = resource.getrusage(resource.RUSAGE_SELF)
        return r.ru_utime + r.ru_stime

    def read(self) -> float:
        t, cpu = time.monotonic(), self._now()
        share = (cpu - self._cpu) / max(t - self._t, 1e-9)
        self._t, self._cpu = t, cpu
        return share
