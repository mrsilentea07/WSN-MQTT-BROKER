"""Per-node PDR and RTT from one run (SPEC §8 logs, metrics of SPEC §9).

    python -m analysis.m2_summary [--motes logs/motes.log] [--sub logs/subscriber.log]

Sensor side (logs/motes.log, lines written by the .csc ScriptRunner):
    <sim_us> <mote> [INFO: App ...] <ts_ms> sensor n2 pub 7 qos=1 msg_id=9
    ... sensor n2 puback 7 rtt_ms=15 rc=0 | retx 7 ... | pub_fail 7 ...
Subscriber side (logs/subscriber.log, only after its last "start" line):
    <ts_ms> subscriber subscriber recv 7 node=n2 via=fog-a ...

PDR = unique (node, seq) at the subscriber / PUBLISHes sent. A QoS1 PUBLISH
with neither puback nor pub_fail yet is still in flight ("pending") and is
left out of the denominator, so stopping a run does not count as a loss.
A QoS0 PUBLISH (qos=0) never gets an answer, so it counts as done at once
(no RTT).
"""

from __future__ import annotations

import argparse
import math
import re
import sys
from dataclasses import dataclass, field
from statistics import mean

_SENSOR = re.compile(r"\bsensor (n\d+) (\S+) (\S+)(.*)$")
_RECV = re.compile(r" subscriber subscriber recv (\d+) node=(n\d+) ")
_START = " subscriber subscriber start "


@dataclass
class NodeStats:
    sent: set[int] = field(default_factory=set)
    qos0: set[int] = field(default_factory=set)
    acked: set[int] = field(default_factory=set)
    failed: set[int] = field(default_factory=set)
    retx: int = 0
    rtt_ms: list[int] = field(default_factory=list)
    recv: set[int] = field(default_factory=set)
    recv_dups: int = 0

    @property
    def pending(self) -> set[int]:
        return self.sent - self.acked - self.failed - self.qos0

    @property
    def pdr(self) -> float | None:
        done = self.sent - self.pending
        return len(self.recv & done) / len(done) if done else None


def _fields(rest: str) -> dict[str, str]:
    return dict(kv.split("=", 1) for kv in rest.split() if "=" in kv)


def parse_motes(lines, stats: dict[str, NodeStats]) -> None:
    for line in lines:
        m = _SENSOR.search(line)
        if not m or not m.group(3).isdigit():
            continue
        node, event, seq, rest = m.group(1), m.group(2), int(m.group(3)), m.group(4)
        s = stats.setdefault(node, NodeStats())
        if event == "pub":
            s.sent.add(seq)
            if _fields(rest).get("qos") == "0":
                s.qos0.add(seq)
        elif event == "puback":
            s.acked.add(seq)
            if "rtt_ms" in (f := _fields(rest)):
                s.rtt_ms.append(int(f["rtt_ms"]))
        elif event == "pub_fail":
            s.failed.add(seq)
        elif event == "retx":
            s.retx += 1


def parse_subscriber(lines, stats: dict[str, NodeStats]) -> None:
    lines = list(lines)
    starts = [i for i, line in enumerate(lines) if _START in line]
    for line in lines[starts[-1] if starts else 0:]:
        m = _RECV.search(line)
        if not m:
            continue
        seq, node = int(m.group(1)), m.group(2)
        s = stats.setdefault(node, NodeStats())
        if seq in s.recv:
            s.recv_dups += 1
        s.recv.add(seq)


def percentile(values: list[int], p: float) -> float:
    """Nearest-rank percentile (p in 0..100)."""
    v = sorted(values)
    return v[max(0, math.ceil(p / 100 * len(v)) - 1)]


def table(stats: dict[str, NodeStats]) -> str:
    head = (f"{'node':<6}{'sent':>6}{'acked':>7}{'fail':>6}{'pend':>6}{'retx':>6}"
            f"{'recv':>6}{'dup':>5}{'PDR':>9}   RTT ms avg / min / p95 / max")
    rows = [head, "-" * len(head + "   ") + "-" * 10]

    def row(name: str, s: NodeStats) -> str:
        pdr = "-" if s.pdr is None else f"{100 * s.pdr:.1f}%"
        rtt = "-" if not s.rtt_ms else (
            f"{mean(s.rtt_ms):.0f} / {min(s.rtt_ms)} / "
            f"{percentile(s.rtt_ms, 95):.0f} / {max(s.rtt_ms)}")
        return (f"{name:<6}{len(s.sent):>6}{len(s.acked):>7}{len(s.failed):>6}"
                f"{len(s.pending):>6}{s.retx:>6}{len(s.recv):>6}{s.recv_dups:>5}{pdr:>9}   {rtt}")

    total = NodeStats()
    for name in sorted(stats, key=lambda n: int(n[1:])):
        s = stats[name]
        rows.append(row(name, s))
        # node ids keep the seq sets apart in the total
        k = int(name[1:]) << 32
        total.sent |= {k | q for q in s.sent}
        total.qos0 |= {k | q for q in s.qos0}
        total.acked |= {k | q for q in s.acked}
        total.failed |= {k | q for q in s.failed}
        total.recv |= {k | q for q in s.recv}
        total.retx += s.retx
        total.recv_dups += s.recv_dups
        total.rtt_ms += s.rtt_ms
    rows.append(rows[1])
    rows.append(row("all", total))
    return "\n".join(rows)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--motes", default="logs/motes.log")
    ap.add_argument("--sub", default="logs/subscriber.log")
    args = ap.parse_args(argv)
    stats: dict[str, NodeStats] = {}
    with open(args.motes, encoding="utf-8", errors="replace") as f:
        parse_motes(f, stats)
    with open(args.sub, encoding="utf-8", errors="replace") as f:
        parse_subscriber(f, stats)
    if not stats:
        print("no sensor data found", file=sys.stderr)
        return 1
    print(table(stats))
    return 0


if __name__ == "__main__":
    sys.exit(main())
