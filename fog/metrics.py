"""Broker load metrics for the controller (SPEC §6 /metrics, #D13).

Two kinds of numbers:
  * container resources, read from cgroup v2 (so load from any process in the container counts,
    e.g. a CPU stress started by the loadgen):
      cpu_pct  CPU used in the last sample period, % of the container's CPU limit
               (cpu.max; without a limit, % of one core, like `top`)
      mem_mb   memory.current
  * broker work, counted by the broker itself:
      rx_rate                   datagrams received per second (sliding WINDOW_S)
      queue_len                 datagrams waiting to be processed now
      proc_latency_ms_p50/p95   arrival -> replies sent, incl. queueing (sliding WINDOW_S)
      busy_pct                  % of the last sample period the worker spent processing
      dropped                   datagrams dropped because the queue was full (total)

sample() is called once per second by the broker's ticker; snapshot() only reads, so polling
/metrics more or less often does not change the numbers.
"""

from __future__ import annotations

import math
import os
import time
from collections import deque
from typing import Callable

WINDOW_S = 5.0           # sliding window for rx_rate and latency percentiles
CGROUP = "/sys/fs/cgroup"


# ---------------------------------------------------------------------------
# cgroup v2 readers (fallbacks for running outside a container, e.g. in tests)
# ---------------------------------------------------------------------------

def read_cpu_usage_s(root: str = CGROUP) -> float:
    """Total CPU time used by the container (s)."""
    try:
        with open(os.path.join(root, "cpu.stat")) as f:
            for line in f:
                key, value = line.split()
                if key == "usage_usec":
                    return int(value) / 1e6
    except OSError:
        pass
    return time.process_time()


def read_cpu_limit_cores(root: str = CGROUP) -> float:
    """CPU limit in cores from cpu.max ("max 100000" = no limit -> 1 core)."""
    try:
        with open(os.path.join(root, "cpu.max")) as f:
            quota, period = f.read().split()
        if quota != "max":
            return int(quota) / int(period)
    except (OSError, ValueError):
        pass
    return 1.0


def read_mem_mb(root: str = CGROUP) -> float:
    try:
        with open(os.path.join(root, "memory.current")) as f:
            return int(f.read()) / 2**20
    except (OSError, ValueError):
        pass
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024
    except OSError:
        pass
    return 0.0


def percentile(values: list[float], p: float) -> float:
    """Nearest-rank percentile (p in 0..100); 0.0 for no values."""
    if not values:
        return 0.0
    v = sorted(values)
    return v[max(0, math.ceil(p / 100 * len(v)) - 1)]


# ---------------------------------------------------------------------------

class Metrics:
    def __init__(self, clock: Callable[[], float] = time.monotonic,
                 cpu_usage: Callable[[], float] = read_cpu_usage_s,
                 cpu_limit: Callable[[], float] = read_cpu_limit_cores,
                 mem_mb: Callable[[], float] = read_mem_mb,
                 window_s: float = WINDOW_S):
        self.clock = clock
        self._cpu_usage = cpu_usage
        self._mem_mb = mem_mb
        self.cpu_limit = cpu_limit()
        self.window_s = window_s
        self._rx: deque[float] = deque()                    # arrival times
        self._lat: deque[tuple[float, float]] = deque()     # (done time, latency ms)
        self._busy_s = 0.0                                  # processing time since last sample
        self.dropped = 0
        self.processed = 0
        self._last_t = clock()
        self._last_cpu = cpu_usage()
        self.cpu_pct = 0.0
        self.busy_pct = 0.0
        self.mem = mem_mb()

    # -- events from the broker's asyncio layer ------------------------------
    def on_rx(self) -> None:
        self._rx.append(self.clock())

    def on_drop(self) -> None:
        self.dropped += 1

    def on_processed(self, latency_ms: float, busy_s: float) -> None:
        self._lat.append((self.clock(), latency_ms))
        self._busy_s += busy_s
        self.processed += 1

    # -- once per second -------------------------------------------------------
    def sample(self) -> None:
        now = self.clock()
        cpu = self._cpu_usage()
        dt = now - self._last_t
        if dt > 0:
            self.cpu_pct = max(0.0, 100.0 * (cpu - self._last_cpu) / dt / self.cpu_limit)
            self.busy_pct = min(100.0, 100.0 * self._busy_s / dt)
        self._last_t, self._last_cpu, self._busy_s = now, cpu, 0.0
        self.mem = self._mem_mb()

    def _trim(self) -> None:
        old = self.clock() - self.window_s
        while self._rx and self._rx[0] < old:
            self._rx.popleft()
        while self._lat and self._lat[0][0] < old:
            self._lat.popleft()

    # -- /metrics -------------------------------------------------------------
    def snapshot(self, **extra: object) -> dict:
        self._trim()
        lat = [ms for _, ms in self._lat]
        return {
            "cpu_pct": round(self.cpu_pct, 1),
            "mem_mb": round(self.mem, 1),
            "rx_rate": round(len(self._rx) / self.window_s, 2),
            "proc_latency_ms_p50": round(percentile(lat, 50), 2),
            "proc_latency_ms_p95": round(percentile(lat, 95), 2),
            "busy_pct": round(self.busy_pct, 1),
            "processed": self.processed,
            "dropped": self.dropped,
            "cpu_limit_cores": self.cpu_limit,
            **extra,
        }
