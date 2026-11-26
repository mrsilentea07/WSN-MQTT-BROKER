"""Sensor numbers per experiment phase (M3, experiments/m3_b0.sh).

    python3 -m analysis.m3_phases [--runner logs/m3_runner.log] [--motes logs/motes.log]
                                  [--sub logs/subscriber.log]

The runner log marks each phase start with the Cooja sim time:
    <ts_ms> runner m3 <phase> - sim_us=<µs> ...
A PUBLISH belongs to the phase in which its `pub` line was written (sim time, column 1 of
motes.log); its puback / retx / pub_fail count there too, even if they come later. Failovers
(`failover` lines) count in the phase where they happen. Delivered = (node, seq) seen at the
subscriber (only mote nodes, open-loop clients n1000+ are ignored).
Per phase: pubs, acked, failed, retx, delivered %, RTT p50/p95/max (ms), failovers.
"""

from __future__ import annotations

import argparse
import bisect
import re
from dataclasses import dataclass, field

from fog.metrics import percentile

_RUNNER = re.compile(r" runner m3 (\S+) - sim_us=(\d+)")
_SENSOR = re.compile(r"^(\d+) .*\bsensor (n\d+) (\S+) (\S+)(.*)$")
_RTT = re.compile(r"rtt_ms=(\d+)")
_RECV = re.compile(r" subscriber subscriber recv (\d+) node=n(\d+) ")


@dataclass
class Phase:
    name: str
    start_us: int
    pubs: set[tuple[str, int]] = field(default_factory=set)
    acked: int = 0
    failed: int = 0
    retx: int = 0
    failovers: int = 0
    rtt_ms: list[float] = field(default_factory=list)


def parse_phases(lines: list[str]) -> list[Phase]:
    return [Phase(m.group(1), int(m.group(2))) for m in map(_RUNNER.search, lines) if m]


def summarize(phases: list[Phase], mote_lines: list[str], sub_lines: list[str]) -> list[dict]:
    starts = [p.start_us for p in phases]
    owner: dict[tuple[str, int], Phase] = {}         # (node, seq) -> phase of its pub
    for line in mote_lines:
        m = _SENSOR.match(line)
        if not m:
            continue
        t, node, event, seq, rest = int(m.group(1)), m.group(2), m.group(3), m.group(4), m.group(5)
        i = bisect.bisect_right(starts, t) - 1
        here = phases[i] if i >= 0 else None
        if event == "failover" and here:
            here.failovers += 1
        if not seq.isdigit():
            continue
        key = (node, int(seq))
        if event == "pub" and here and key not in owner:
            owner[key] = here
            here.pubs.add(key)
        elif key in owner:
            ph = owner[key]
            if event == "puback":
                ph.acked += 1
                if r := _RTT.search(rest):
                    ph.rtt_ms.append(float(r.group(1)))
            elif event == "pub_fail":
                ph.failed += 1
            elif event == "retx":
                ph.retx += 1
    recv = {(f"n{m.group(2)}", int(m.group(1))) for m in map(_RECV.search, sub_lines)
            if m and int(m.group(2)) < 1000}
    rows = []
    for p in phases:
        if p.name == "end":
            continue
        n = len(p.pubs)
        rows.append({"phase": p.name, "pubs": n, "acked": p.acked, "failed": p.failed,
                     "retx": p.retx,
                     "delivered_pct": round(100 * len(p.pubs & recv) / n, 1) if n else 0.0,
                     "rtt_p50": percentile(p.rtt_ms, 50), "rtt_p95": percentile(p.rtt_ms, 95),
                     "rtt_max": max(p.rtt_ms, default=0.0), "failovers": p.failovers})
    return rows


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--runner", default="logs/m3_runner.log")
    ap.add_argument("--motes", default="logs/motes.log")
    ap.add_argument("--sub", default="logs/subscriber.log")
    a = ap.parse_args(argv)
    read = lambda path: open(path, encoding="utf-8", errors="replace").read().splitlines()
    rows = summarize(parse_phases(read(a.runner)), read(a.motes), read(a.sub))
    cols = list(rows[0]) if rows else []
    print(" ".join(f"{c:>13}" for c in cols))
    for r in rows:
        print(" ".join(f"{r[c]:>13}" for c in cols))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
