"""CPU stress inside a fog container (loadgen scenario α, plan Tue 24).

Burns `--load` of one core (0..1, duty cycle per 100 ms slot) for `--duration` s, starting
after `--delay` s. It runs as a separate process in the container, so the container's cgroup
CPU (cpu_pct in /metrics, #D14) sees it, while the broker itself gets less CPU.

    docker exec -d fog-a python -m loadgen.stress --load 0.8 --delay 60 --duration 120

Log (SPEC §8, component `loadgen`, node `stress`): stress_start load= duration_s= | stress_stop
"""

from __future__ import annotations

import argparse
import sys
import time

from fog.eventlog import log_event

SLOT_S = 0.1     # one duty cycle: busy load*SLOT_S, then sleep the rest


def stress(load: float, duration_s: float, slot_s: float = SLOT_S) -> int:
    """Burn `load` of one core for `duration_s`. Returns the number of slots run."""
    if not 0 < load <= 1:
        raise ValueError("load must be in (0, 1]")
    end = time.monotonic() + duration_s
    slots = 0
    while (now := time.monotonic()) < end:
        busy_until = now + load * slot_s
        while time.monotonic() < busy_until:
            pass
        rest = slot_s - (time.monotonic() - now)
        if rest > 0:
            time.sleep(rest)
        slots += 1
    return slots


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--load", type=float, default=0.8, help="fraction of one core, 0..1")
    p.add_argument("--duration", type=float, default=60.0, help="seconds of stress")
    p.add_argument("--delay", type=float, default=0.0, help="seconds to wait before starting")
    a = p.parse_args(argv)
    if a.delay > 0:
        time.sleep(a.delay)
    log_event("loadgen", "stress", "stress_start", load=a.load, duration_s=a.duration)
    stress(a.load, a.duration)
    log_event("loadgen", "stress", "stress_stop")
    return 0


if __name__ == "__main__":
    sys.exit(main())
