"""Plots of one experiment run (plan Tue 1 Dec, person A, first version).

    python3 -m analysis.plots experiments/results/m4-ctrl-n25/20261128-134740 [more run folders]

Reads the same run folder as analysis/parse_run and writes next to it:

    timeline.png   four panels on one time axis (seconds since the runner's run_start):
                   1. RTT of every PUBACK (dots) and the p95 per 10 s bin (line)
                   2. delivery per 10 s bin: % of the PUBLISHes sent in the bin that reached the
                      subscriber
                   3. CPU of every fog node (controller samples, % of its CPU limit)
                   4. ACTIVE clients of every fog node (controller samples)
                   Moves (live migration `activated`, B1 `redirect`) are dashed vertical lines,
                   the runner's phase marks (p1_stress, migrate, ...) dotted ones.
    energy.png     radio TX time per sensor during the window (Energest, ms)

Sensor lines carry the Cooja time, the others the wall clock; the runner's `sync` gives the offset
(as in parse_run). Collecting the series is plain Python (tested); matplotlib is imported only to
draw, so the tests run where it is not installed (the fog image). Run it on the host.
"""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass, field

from analysis.m2_summary import percentile
from analysis.parse_run import (_NODE_EVENT, _RECV, NodeExtra, Timeline, delta, fields,
                                in_window, parse_extra, parse_migrations, parse_runner,
                                read_lines, sim_ms_of)

BIN_S = 10                                   # = publish interval: one PUBLISH per sensor per bin

# Reference categorical palette (dataviz skill, light mode), in fixed order per fog node, so a
# node keeps its colour in every figure. Single-series panels use slot 1.
FOG_COLORS = {"fog-a": "#257de0", "fog-b": "#f47230", "fog-c": "#00b894"}
SERIES_1 = "#257de0"
TEXT = "#191919"
TEXT_2 = "#666666"
GRID = "#e5e5e5"


@dataclass
class RunSeries:
    name: str = ""
    rtt: list[tuple[float, int]] = field(default_factory=list)          # (t_s, rtt_ms)
    pubs: list[tuple[float, bool]] = field(default_factory=list)        # (t_s, delivered)
    fog: dict[str, list[tuple[float, float, int]]] = field(default_factory=dict)  # (t, cpu, clients)
    moves: list[tuple[float, str]] = field(default_factory=list)        # (t_s, "MIG" | "B1")
    marks: list[tuple[float, str]] = field(default_factory=list)        # runner phases
    tx_ms: dict[str, int] = field(default_factory=dict)                 # sensor -> radio TX ms
    end_s: float = 0.0


def _t(wall_ms: int, t: Timeline) -> float:
    return (wall_ms - t.start_wall_ms) / 1000


def _t_sim(sim_ms: int, t: Timeline) -> float:
    """Cooja time -> seconds since run_start (the sync offset is not needed: same clock)."""
    return (sim_ms - t.start_sim_ms) / 1000


def collect(run_dir: str) -> RunSeries:
    logs = os.path.join(run_dir, "logs")
    runner = read_lines(os.path.join(logs, "runner.log"))
    t = parse_runner(runner)
    s = RunSeries(name=os.path.basename(os.path.dirname(os.path.normpath(run_dir))))

    # sensors: RTT per puback, every PUBLISH of the window and whether it was delivered
    motes = in_window(read_lines(os.path.join(logs, "motes.log")), t)
    delivered: set[tuple[str, int]] = set()
    for line in read_lines(os.path.join(logs, "subscriber.log")):
        m = _RECV.match(line)
        if m:
            delivered.add((m.group(3), int(m.group(2))))
    answered: set[tuple[str, int]] = set()       # QoS 1 PUBLISHes with a PUBACK or pub_fail
    sent: list[tuple[float, str, int, bool]] = []  # (t, node, seq, qos0)
    for line in motes:
        m = _NODE_EVENT.search(line)
        ms = sim_ms_of(line)
        if not m or ms is None:
            continue
        node, event = m.group(1), m.group(2)
        if int(node[1:]) >= 100:
            continue                                       # fake sensors / loadgen clients
        seq = line[m.end():].split(" ", 1)[0]
        if not seq.isdigit():
            continue
        if event == "puback" and "rtt_ms" in fields(line):
            s.rtt.append((_t_sim(ms, t), int(fields(line)["rtt_ms"])))
        if event in ("puback", "pub_fail"):
            answered.add((node, int(seq)))
        elif event == "pub":
            sent.append((_t_sim(ms, t), node, int(seq), fields(line).get("qos") == "0"))
    # a QoS 1 PUBLISH still in flight at the end is left out, as in parse_run (pending)
    s.pubs = [(x, (node, q) in delivered) for x, node, q, qos0 in sent
              if qos0 or (node, q) in answered]
    extra: dict[str, NodeExtra] = parse_extra(motes)
    for node, x in extra.items():
        tx = delta(x.energest, "tx")
        if tx != "" and int(node[1:]) < 100:
            s.tx_ms[node] = int(tx)

    # fog nodes: controller samples (the CPU is the load when LOAD_METRIC=cpu_pct)
    for line in read_lines(os.path.join(logs, "controller.log")):
        parts = line.split()
        if len(parts) < 4 or parts[3] != "sample":
            continue
        f = fields(line)
        cpu = f.get("cpu_pct", f.get("load") if f.get("metric") == "cpu_pct" else None)
        if "node" not in f or cpu is None:
            continue                                       # unreachable / other metric
        s.fog.setdefault(f["node"], []).append(
            (_t(int(parts[0]), t), float(cpu), int(f.get("clients", 0))))

    # moves (source side) and the runner's own phase marks
    fog_logs = {fn[len("docker-"):-len(".log")]: read_lines(os.path.join(run_dir, fn))
                for fn in sorted(os.listdir(run_dir))
                if fn.startswith("docker-fog-") and fn.endswith(".log")}
    for mig in parse_migrations(fog_logs):
        if mig.aborted is None:
            when = mig.activated_wall_ms or mig.start_wall_ms
            s.moves.append((_t(when, t), "B1" if mig.kind == "redirect" else "MIG"))
    for line in runner:
        parts = line.split()
        if len(parts) >= 4 and parts[1] == "runner" and parts[2] != "run" and parts[3] != "end":
            s.marks.append((_t(int(parts[0]), t), parts[3]))

    ends = [x for x, _ in s.rtt] + [x for x, _ in s.pubs]
    if t.end_sim_ms is not None:
        ends.append(_t_sim(t.end_sim_ms, t))
    s.end_s = max(ends, default=0.0)
    return s


def bins(pubs: list[tuple[float, bool]], width: float = BIN_S) -> list[tuple[float, float]]:
    """(bin centre, % delivered) for every bin with at least one PUBLISH (empty bins left out;
    see gaps() to draw them as breaks)."""
    by_bin: dict[int, list[bool]] = {}
    for x, ok in pubs:
        if x >= 0:
            by_bin.setdefault(int(x // width), []).append(ok)
    return [((b + 0.5) * width, 100.0 * sum(v) / len(v)) for b, v in sorted(by_bin.items())]


def rtt_p95(rtt: list[tuple[float, int]], width: float = BIN_S) -> list[tuple[float, float]]:
    by_bin: dict[int, list[int]] = {}
    for x, ms in rtt:
        if x >= 0:
            by_bin.setdefault(int(x // width), []).append(ms)
    return [((b + 0.5) * width, percentile(v, 95)) for b, v in sorted(by_bin.items())]


def gaps(points: list[tuple[float, float]], width: float = BIN_S
         ) -> tuple[list[float], list[float]]:
    """x, y lists with a NaN between bins that are not neighbours, so a line is not drawn
    across a stretch with no data (e.g. no PUBACK at all during a failover)."""
    xs: list[float] = []
    ys: list[float] = []
    for x, y in points:
        if xs and x - xs[-1] > width * 1.5:
            xs.append((xs[-1] + x) / 2)
            ys.append(float("nan"))
        xs.append(x)
        ys.append(y)
    return xs, ys


# ---------------------------------------------------------------------------
# Drawing (matplotlib only from here on)
# ---------------------------------------------------------------------------

def _style(ax, ylabel: str) -> None:
    ax.set_ylabel(ylabel, color=TEXT_2, fontsize=9)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=TEXT_2, labelsize=8, length=0)


def _events(ax, s: RunSeries, labels: bool) -> None:
    """Runner marks dotted, moves dashed; labels (top panel only) step down one row when the
    previous label is closer than ~8% of the axis, so near events do not overprint."""
    events = sorted([(x, label, False) for x, label in s.marks if 0 <= x <= s.end_s] +
                    [(x, kind, True) for x, kind in s.moves if 0 <= x <= s.end_s])
    near = 0.08 * max(s.end_s, 1)
    row, last_x = 0, None
    for x, label, move in events:
        ax.axvline(x, color=TEXT if move else TEXT_2, linewidth=1.0 if move else 0.8,
                   linestyle="--" if move else ":")
        if not labels:
            continue
        row = row + 1 if last_x is not None and x - last_x < near else 0
        last_x = x
        ax.annotate(label, (x, 1), xycoords=("data", "axes fraction"),
                    xytext=(3, -2 - 10 * (row % 4)), textcoords="offset points", va="top",
                    fontsize=7, color=TEXT if move else TEXT_2,
                    fontweight="bold" if move else "normal")


def draw_timeline(s: RunSeries, out: str) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import MaxNLocator

    fig, axes = plt.subplots(4, 1, figsize=(10, 9), sharex=True,
                             gridspec_kw={"height_ratios": [3, 1.5, 2, 1.5]})
    ax_rtt, ax_pdr, ax_cpu, ax_cli = axes

    if s.rtt:
        ax_rtt.scatter([x for x, _ in s.rtt], [y for _, y in s.rtt], s=6, color=SERIES_1,
                       alpha=0.25, linewidths=0, label="RTT ανά PUBACK")
        ax_rtt.plot(*gaps(rtt_p95(s.rtt)), color=TEXT, linewidth=2, label=f"p95 ανά {BIN_S} s")
        ax_rtt.set_ylim(bottom=0)
        ax_rtt.legend(loc="lower right", bbox_to_anchor=(1, 1), ncol=2, fontsize=8,
                      frameon=False, markerscale=2)
    _style(ax_rtt, "RTT (ms)")

    pdr = bins(s.pubs)
    if pdr:
        ax_pdr.plot(*gaps(pdr), color=SERIES_1, linewidth=2)
        low = min(y for _, y in pdr)
        ax_pdr.set_ylim(min(90.0, low - 5), 101)
    _style(ax_pdr, f"παράδοση\nανά {BIN_S} s (%)")

    for node in sorted(s.fog):
        pts = s.fog[node]
        color = FOG_COLORS.get(node, TEXT_2)
        ax_cpu.plot([p[0] for p in pts], [p[1] for p in pts], color=color, linewidth=1.5,
                    label=node)
        ax_cli.step([p[0] for p in pts], [p[2] for p in pts], where="post", color=color,
                    linewidth=2, label=node)
    if s.fog:
        ax_cpu.set_ylim(0, 105)
        ax_cpu.legend(loc="upper right", fontsize=8, frameon=False, ncol=len(s.fog))
        ax_cli.set_ylim(bottom=0)
        ax_cli.yaxis.set_major_locator(MaxNLocator(integer=True))
        ax_cli.legend(loc="upper right", fontsize=8, frameon=False, ncol=len(s.fog))
    _style(ax_cpu, "CPU fog (%)")
    _style(ax_cli, "clients")

    for i, ax in enumerate(axes):
        _events(ax, s, labels=(i == 0))
        ax.set_xlim(0, max(s.end_s, 1))
    ax_cli.set_xlabel("χρόνος από την αρχή του run (s)", color=TEXT_2, fontsize=9)
    fig.suptitle(s.name, x=0.06, ha="left", fontsize=11, color=TEXT)
    fig.tight_layout()
    fig.savefig(out, dpi=150)
    plt.close(fig)


def draw_energy(s: RunSeries, out: str) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    nodes = sorted(s.tx_ms, key=lambda n: int(n[1:]))
    fig, ax = plt.subplots(figsize=(max(5, 0.3 * len(nodes) + 2), 3))
    ax.bar(nodes, [s.tx_ms[n] for n in nodes], color=SERIES_1, width=0.7)
    _style(ax, "χρόνος TX (ms)")
    ax.tick_params(axis="x", rotation=90)
    ax.set_title(f"{s.name}: χρόνος εκπομπής ραδιοφώνου ανά αισθητήρα (Energest)",
                 loc="left", fontsize=10, color=TEXT)
    fig.tight_layout()
    fig.savefig(out, dpi=150)
    plt.close(fig)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("runs", nargs="+", help="run folders made by experiments/run.sh")
    args = ap.parse_args(argv)
    for run_dir in args.runs:
        s = collect(run_dir)
        draw_timeline(s, os.path.join(run_dir, "timeline.png"))
        if s.tx_ms:
            draw_energy(s, os.path.join(run_dir, "energy.png"))
        print(f"{run_dir}: {len(s.rtt)} rtt, {len(s.pubs)} pub, moves={len(s.moves)} -> "
              f"timeline.png{' energy.png' if s.tx_ms else ''}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
