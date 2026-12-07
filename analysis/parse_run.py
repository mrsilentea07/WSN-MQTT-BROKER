"""Log parser: one experiment run folder -> CSV files (plan Fri 27 Nov, person A, #D20).

    python3 -m analysis.parse_run experiments/results/mig-n10/20261127-140000 [more run folders]

Reads the folder that experiments/run.sh collected (logs/motes.log, logs/subscriber.log,
logs/runner.log, docker-fog-*.log, logs/loadgen.log, scenario.env, meta.txt) and writes next to it:

    nodes.csv   one row per sensor: PUBLISH counts, PDR, RTT, retx, broker changes, energy
    run.csv     one row for the run: scenario settings, totals, migration numbers (empty if none)

Measurement window: only what the sensors sent after the runner's `run_start` (the warm-up while
the sensors connect is left out). Sensor lines use the Cooja time, container lines the wall clock;
the runner's `sync` line gives the offset between the two, so a migration (wall clock, agent log)
can be placed on the sensor timeline.

Definitions (SPEC §9):
- PDR, RTT, pending: as in analysis/m2_summary (a PUBLISH still in flight at the end is left out).
- mig_downtime_ms: FREEZE -> ACTIVATE_ACK, from the agent (`mig_done downtime_ms=`).
- gap_mig_max_ms / gap_mig_avg_ms: per sensor, time between the last reception at the subscriber
  before the migration and the first one after it; max and mean over sensors (and moves). Without any
  effect of the migration this equals the publish interval (10 s).
- loss_mig: PUBLISHes sent in [migration - 10 s, migration + 10 s] that ended in pub_fail.
- move_kind: "mig" (live migration, moment = source `activated`) or "redirect" (B1, #D22, moment =
  the source broker `redirect` line, no downtime/size columns). Gaps and losses are taken around
  every move of the run (node gap = the largest); downtime/size/rounds come from the first move.
- energy: Energest TX/RX radio time (ms) between the first and the last `energest` line in the
  window (they are cumulative); stats counters the same way.
"""

from __future__ import annotations

import argparse
import csv
import os
import re
import sys
from dataclasses import dataclass, field
from statistics import mean

from analysis.m2_summary import NodeStats, parse_motes, parse_subscriber, percentile

LOSS_WINDOW_MS = 10_000      # SPEC §9: losses during a migration, ±10 s

_KV = re.compile(r"(\w+)=(\S+)")
_NODE_EVENT = re.compile(r"\bsensor (n\d+) (\S+) ")
_RECV = re.compile(r"^(\d+) subscriber subscriber recv (\d+) node=(n\d+) ")

NODE_COLUMNS = ["scenario", "run", "node", "sent", "acked", "failed", "pending", "retx", "recv",
                "dups", "pdr", "rtt_avg_ms", "rtt_p50_ms", "rtt_p95_ms", "rtt_max_ms",
                "gwinfo", "failovers", "tx_ms", "rx_ms", "msg_tx", "msg_rx", "ip_fwd",
                "gap_mig_ms", "loss_mig"]
RUN_COLUMNS = ["scenario", "run", "commit", "ok", "sensors", "load", "ctrl_mode", "publish_qos", "publish_interval_s",
               "full_reconnect", "window_s", "sent", "acked", "failed", "pending", "retx", "recv",
               "dups", "pdr", "rtt_avg_ms", "rtt_p50_ms", "rtt_p95_ms", "rtt_max_ms", "gwinfo",
               "failovers", "tx_ms_avg", "move_kind", "migrations", "mig_aborts", "mig_downtime_ms",
               "mig_size_bytes", "mig_rounds", "mig_forwarded", "mig_forward_ms",
               "mig_duration_ms", "gap_mig_max_ms", "gap_mig_avg_ms", "loss_mig",
               "ol_sent", "ol_lost", "ctrl_decisions"]


def fields(line: str) -> dict[str, str]:
    return dict(_KV.findall(line))


def read_lines(path: str) -> list[str]:
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8", errors="replace") as f:
        return f.read().splitlines()


def read_env(path: str) -> dict[str, str]:
    """KEY=VALUE file (scenario.env, meta.txt); comments and blank lines skipped."""
    out = {}
    for line in read_lines(path):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip()
    return out


# ---------------------------------------------------------------------------
# Timeline: run window and the Cooja <-> wall clock offset (runner.log)
# ---------------------------------------------------------------------------

@dataclass
class Timeline:
    start_sim_ms: int = 0              # run_start in Cooja time
    end_sim_ms: int | None = None      # run_end in Cooja time (None = until the end of the log)
    offset_ms: int | None = None       # wall_ms - sim_ms (from `sync`)
    start_wall_ms: int = 0

    def to_sim(self, wall_ms: int) -> int | None:
        return None if self.offset_ms is None else wall_ms - self.offset_ms


def parse_runner(lines: list[str]) -> Timeline:
    t = Timeline()
    for line in lines:
        parts = line.split()
        if len(parts) < 4 or parts[1] != "runner" or parts[2] != "run":
            continue
        f = fields(line)
        event = parts[3]
        if event == "run_start":
            t.start_sim_ms = int(f.get("sim_us", 0)) // 1000
            t.start_wall_ms = int(parts[0])
        elif event == "sync" and "sim_ms" in f and "wall_ms" in f:
            t.offset_ms = int(f["wall_ms"]) - int(f["sim_ms"])
        elif event == "run_end":
            t.end_sim_ms = int(f.get("sim_us", 0)) // 1000
    return t


def sim_ms_of(mote_line: str) -> int | None:
    head = mote_line.split(" ", 1)[0]
    return int(head) // 1000 if head.isdigit() else None


_ANSWERS = ("puback", "pub_fail", "retx")


def in_window(mote_lines: list[str], t: Timeline) -> list[str]:
    """Mote lines of the measurement window. A PUBLISH counts if it was sent in the window;
    its puback / retx / pub_fail count with it, even when they come after run_end. Answers to
    a PUBLISH sent before run_start are left out (else acked > sent)."""
    def inside(ms: int | None) -> bool:
        return ms is not None and ms >= t.start_sim_ms and (
            t.end_sim_ms is None or ms <= t.end_sim_ms)

    in_pubs: set[tuple[str, str]] = set()
    out = []
    for line in mote_lines:
        ms = sim_ms_of(line)
        m = _NODE_EVENT.search(line)
        event = m.group(2) if m else None
        seq = line[m.end():].split(" ", 1)[0] if m else ""
        if event == "pub":
            if inside(ms):
                in_pubs.add((m.group(1), seq))
                out.append(line)
        elif event in _ANSWERS and seq.isdigit():
            if (m.group(1), seq) in in_pubs:
                out.append(line)
        elif inside(ms):
            out.append(line)
    return out


# ---------------------------------------------------------------------------
# Extra per-sensor numbers (not in m2_summary)
# ---------------------------------------------------------------------------

@dataclass
class NodeExtra:
    gwinfo: int = 0
    failovers: int = 0
    energest: list[dict[str, int]] = field(default_factory=list)   # cumulative, in order
    stats: list[dict[str, int]] = field(default_factory=list)
    pubs: list[tuple[int, int]] = field(default_factory=list)      # (sim_ms, seq)
    failed: set[int] = field(default_factory=set)


def parse_extra(lines: list[str]) -> dict[str, NodeExtra]:
    out: dict[str, NodeExtra] = {}
    for line in lines:
        m = _NODE_EVENT.search(line)
        if not m:
            continue
        node, event = m.group(1), m.group(2)
        x = out.setdefault(node, NodeExtra())
        f = fields(line[m.end():])
        if event == "gwinfo":
            x.gwinfo += 1
        elif event == "failover":
            x.failovers += 1
        elif event == "energest":
            x.energest.append({k: int(v) for k, v in f.items() if v.isdigit()})
        elif event == "stats":
            x.stats.append({k: int(v) for k, v in f.items() if v.isdigit()})
        elif event in ("pub", "pub_fail"):
            seq = line[m.end():].split(" ", 1)[0]
            if seq.isdigit():
                if event == "pub":
                    x.pubs.append((sim_ms_of(line) or 0, int(seq)))
                else:
                    x.failed.add(int(seq))
    return out


def delta(series: list[dict[str, int]], key: str) -> int | str:
    """Last minus first value of a cumulative counter, "" if fewer than two samples."""
    vals = [s[key] for s in series if key in s]
    return vals[-1] - vals[0] if len(vals) >= 2 else ""


# ---------------------------------------------------------------------------
# Migrations (agent lines in docker-fog-*.log) and the subscriber gap around them
# ---------------------------------------------------------------------------

@dataclass
class Migration:
    mig_id: str
    src: str
    start_wall_ms: int
    activated_wall_ms: int | None = None
    done: dict[str, str] | None = None
    aborted: str | None = None
    kind: str = "mig"                     # "mig" (live migration) or "redirect" (B1, #D22)


def parse_migrations(lines_by_node: dict[str, list[str]]) -> list[Migration]:
    """Source-side view of every migration: mig_start, mig_phase activated, mig_done/mig_abort.
    A B1 redirect (broker `redirect clients=N`, N > 0) counts as a move too, kind="redirect":
    its moment is the redirect line, it has no downtime/size of its own."""
    migs: dict[str, Migration] = {}
    for node, lines in lines_by_node.items():
        for line in lines:
            parts = line.split()
            if len(parts) >= 4 and parts[1] == "broker" and parts[3] == "redirect":
                f = fields(line)
                if int(f.get("clients", 0)) > 0:
                    mid = f"redirect-{parts[0]}"
                    migs[mid] = Migration(mid, node, int(parts[0]), int(parts[0]),
                                          {"clients": f["clients"]}, kind="redirect")
                continue
            if len(parts) < 4 or parts[1] != "agent":
                continue
            event, f = parts[3], fields(line)
            mid = f.get("mig_id")
            if event == "mig_start" and mid:
                migs[mid] = Migration(mid, node, int(parts[0]))
            elif mid in migs and migs[mid].src == node:
                m = migs[mid]
                if event == "mig_phase" and f.get("phase") == "activated":
                    m.activated_wall_ms = int(parts[0])
                elif event == "mig_done":
                    m.done = f
                elif event == "mig_abort":
                    m.aborted = f.get("reason", "?")
    return sorted(migs.values(), key=lambda m: m.start_wall_ms)


def recv_times(sub_lines: list[str]) -> dict[str, list[int]]:
    """Wall-clock times of the receptions per sensor (after the subscriber's last start)."""
    starts = [i for i, line in enumerate(sub_lines) if " subscriber subscriber start " in line]
    out: dict[str, list[int]] = {}
    for line in sub_lines[starts[-1] if starts else 0:]:
        m = _RECV.match(line)
        if m:
            out.setdefault(m.group(3), []).append(int(m.group(1)))
    return out


def gap_around(times: list[int], t_ms: int) -> int | None:
    """Time between the last reception before t_ms and the first one after it."""
    before = [x for x in times if x <= t_ms]
    after = [x for x in times if x > t_ms]
    return after[0] - before[-1] if before and after else None


# ---------------------------------------------------------------------------
# One run
# ---------------------------------------------------------------------------

def _fmt(x: float | int | None, digits: int = 1) -> str | int:
    if x is None or x == "":
        return ""
    return round(x, digits) if isinstance(x, float) else x


def _rtt(values: list[int]) -> tuple:
    if not values:
        return ("", "", "", "")
    return (round(mean(values), 1), percentile(values, 50), percentile(values, 95), max(values))


def parse(run_dir: str) -> tuple[list[dict], dict]:
    """-> (rows for nodes.csv, row for run.csv)."""
    logs = os.path.join(run_dir, "logs")
    scen = read_env(os.path.join(run_dir, "scenario.env"))
    meta = read_env(os.path.join(run_dir, "meta.txt"))
    name = scen.get("NAME") or meta.get("name") or os.path.basename(os.path.dirname(run_dir))
    run = os.path.basename(os.path.normpath(run_dir))
    t = parse_runner(read_lines(os.path.join(logs, "runner.log")))

    motes = in_window(read_lines(os.path.join(logs, "motes.log")), t)
    sub_lines = read_lines(os.path.join(logs, "subscriber.log"))
    stats: dict[str, NodeStats] = {}
    parse_motes(motes, stats)
    parse_subscriber(sub_lines, stats)
    extra = parse_extra(motes)

    fog_logs = {}
    for fname in sorted(os.listdir(run_dir)):
        if fname.startswith("docker-fog-") and fname.endswith(".log"):
            fog_logs[fname[len("docker-"):-len(".log")]] = read_lines(os.path.join(run_dir, fname))
    migs = parse_migrations(fog_logs)
    done = [m for m in migs if m.done is not None and m.done.get("forward_end") != "error"]
    first = done[0] if done else None
    moves_wall = [m.activated_wall_ms or m.start_wall_ms for m in done]   # every move counts
    moves_sim = [x for x in (t.to_sim(w) for w in moves_wall) if x is not None]
    recvs = recv_times(sub_lines)

    nodes, total, gaps, loss_total = [], NodeStats(), [], 0
    for node in sorted(stats, key=lambda n: int(n[1:])):
        if int(node[1:]) >= 100:
            continue                                  # fake sensors / loadgen clients, not motes
        s, x = stats[node], extra.get(node, NodeExtra())
        if not s.sent:
            continue
        node_gaps = [g for g in (gap_around(recvs.get(node, []), w) for w in moves_wall)
                     if g is not None]
        gap = max(node_gaps) if node_gaps else None
        loss = ""
        if moves_sim:
            window = {q for ms, q in x.pubs if any(abs(ms - tm) <= LOSS_WINDOW_MS for tm in moves_sim)}
            loss = len(window & x.failed)
            loss_total += loss
        gaps += node_gaps
        avg, p50, p95, mx = _rtt(s.rtt_ms)
        nodes.append({
            "scenario": name, "run": run, "node": node, "sent": len(s.sent),
            "acked": len(s.acked), "failed": len(s.failed), "pending": len(s.pending),
            "retx": s.retx, "recv": len(s.recv & s.sent), "dups": s.recv_dups,
            "pdr": _fmt(None if s.pdr is None else 100 * s.pdr, 2),
            "rtt_avg_ms": avg, "rtt_p50_ms": p50, "rtt_p95_ms": p95, "rtt_max_ms": mx,
            "gwinfo": x.gwinfo, "failovers": x.failovers,
            "tx_ms": delta(x.energest, "tx"), "rx_ms": delta(x.energest, "rx"),
            "msg_tx": delta(x.stats, "msg_tx"), "msg_rx": delta(x.stats, "msg_rx"),
            "ip_fwd": delta(x.stats, "ip_fwd"),
            "gap_mig_ms": "" if gap is None else gap, "loss_mig": loss,
        })
        k = int(node[1:]) << 32                       # keep the seq sets of the nodes apart
        total.sent |= {k | q for q in s.sent}
        total.qos0 |= {k | q for q in s.qos0}
        total.acked |= {k | q for q in s.acked}
        total.failed |= {k | q for q in s.failed}
        total.recv |= {k | q for q in s.recv}
        total.retx += s.retx
        total.recv_dups += s.recv_dups
        total.rtt_ms += s.rtt_ms

    loadgen = [fields(line) for line in read_lines(os.path.join(logs, "loadgen.log"))
               if " ol_done " in line]
    ctrl = read_lines(os.path.join(logs, "controller.log"))
    window_end = t.end_sim_ms if t.end_sim_ms is not None else max(
        (sim_ms_of(line) or 0 for line in motes), default=t.start_sim_ms)
    tx = [n["tx_ms"] for n in nodes if n["tx_ms"] != ""]
    avg, p50, p95, mx = _rtt(total.rtt_ms)
    d = first.done if first else {}
    row = {
        "scenario": name, "run": run, "commit": meta.get("commit", ""), "ok": meta.get("ok", ""),
        "sensors": scen.get("SENSORS", len(nodes)), "load": scen.get("LOAD", ""),
        "ctrl_mode": scen.get("CTRL_MODE", "B0"), "publish_qos": scen.get("PUBLISH_QOS", "1"),
        "publish_interval_s": scen.get("PUBLISH_INTERVAL_S", "10"),
        "full_reconnect": scen.get("FULL_RECONNECT", "0"),
        "window_s": round((window_end - t.start_sim_ms) / 1000, 1),
        "sent": len(total.sent), "acked": len(total.acked), "failed": len(total.failed),
        "pending": len(total.pending), "retx": total.retx, "recv": len(total.recv & total.sent),
        "dups": total.recv_dups,
        "pdr": _fmt(None if total.pdr is None else 100 * total.pdr, 2),
        "rtt_avg_ms": avg, "rtt_p50_ms": p50, "rtt_p95_ms": p95, "rtt_max_ms": mx,
        "gwinfo": sum(n["gwinfo"] for n in nodes), "failovers": sum(n["failovers"] for n in nodes),
        "tx_ms_avg": round(mean(tx), 1) if tx else "",
        "move_kind": first.kind if first else "",
        "migrations": len(done), "mig_aborts": sum(1 for m in migs if m.aborted),
        "mig_downtime_ms": d.get("downtime_ms", ""), "mig_size_bytes": d.get("size_bytes", ""),
        "mig_rounds": d.get("rounds", ""), "mig_forwarded": d.get("forwarded", ""),
        "mig_forward_ms": d.get("forward_ms", ""), "mig_duration_ms": d.get("duration_ms", ""),
        "gap_mig_max_ms": max(gaps) if gaps else "",
        "gap_mig_avg_ms": round(mean(gaps), 1) if gaps else "",
        "loss_mig": loss_total if moves_sim else "",
        "ol_sent": sum(int(f.get("sent", 0)) for f in loadgen) if loadgen else "",
        "ol_lost": sum(int(f.get("lost", 0)) for f in loadgen) if loadgen else "",
        "ctrl_decisions": sum(1 for line in ctrl if " decide " in line),
    }
    return nodes, row


def write_csv(path: str, columns: list[str], rows: list[dict]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columns)
        w.writeheader()
        w.writerows(rows)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("runs", nargs="+", help="run folders made by experiments/run.sh")
    args = ap.parse_args(argv)
    for run_dir in args.runs:
        nodes, row = parse(run_dir)
        write_csv(os.path.join(run_dir, "nodes.csv"), NODE_COLUMNS, nodes)
        write_csv(os.path.join(run_dir, "run.csv"), RUN_COLUMNS, [row])
        mig = (f" migrations={row['migrations']} downtime_ms={row['mig_downtime_ms']} "
               f"gap_max_ms={row['gap_mig_max_ms']} loss={row['loss_mig']}"
               if row["migrations"] else "")
        print(f"{run_dir}: sensors={len(nodes)} sent={row['sent']} pdr={row['pdr']} "
              f"rtt_p95={row['rtt_p95_ms']}{mig}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
