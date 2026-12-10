"""Final figures of the report: mean ± 95% CI over the repetitions (plan Mon 7 Dec, M6).

    python3 -m analysis.final_plots [--results experiments/results] [--out docs/figures]

Reads the three collected tables (no raw logs needed):

    main/all_runs.csv            B0 / B1 / P x n10/25/50 x 3 reps
    sweep1/all_runs.csv          publish interval 30/10/2 s x B1 / P x 3 reps
    sweep2/state_sweep_all.csv   0/10/100/500 pseudo-clients x 3 migrations

and writes into --out:

    main_pdr.png          1. PDR per network size, one bar per system
    main_gap.png          2. longest delivery gap around the move (B1, P)
    main_failovers.png    3. failovers per run (B1, P)
    main_energy.png       3b. radio TX time per sensor over the window (Energest, all systems)
    s1_gap.png            4. longest gap vs publish interval
    s1_loss.png           5. lost PUBLISHes in the ±10 s window vs publish interval
    s2_times.png          6. precopy / downtime / handover vs clients (log axis)
    s2_snapshot.png       7. snapshot size vs clients
    summary_table.csv     every plotted value as mean, CI half-width, n

The CI uses Student's t (3 reps -> 2 degrees of freedom -> t = 4.303), not 1.96. The statistics are
plain Python (tested); matplotlib is imported only to draw, as in analysis/plots.
"""

from __future__ import annotations

import argparse
import csv
import math
import os
import sys

# two-sided 95% Student t, by degrees of freedom (we never have more than a handful of reps)
T95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262}

SYSTEM_NAMES = {"B0": "B0 (static)", "B1": "B1 (reconnect)", "P": "P (live migration)"}
SYSTEM_COLORS = {"B0": "#9e9e9e", "B1": "#d95f02", "P": "#1b9e77"}


def mean_ci(values: list[float]) -> tuple[float, float, int]:
    """Mean, half-width of the 95% CI, and how many values. One value -> half-width 0."""
    n = len(values)
    if n == 0:
        return math.nan, math.nan, 0
    mean = sum(values) / n
    if n == 1:
        return mean, 0.0, 1
    variance = sum((v - mean) ** 2 for v in values) / (n - 1)
    t = T95.get(n - 1, 1.96)
    return mean, t * math.sqrt(variance / n), n


def read_csv(path: str) -> list[dict[str, str]]:
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def system_of(row: dict[str, str]) -> str:
    """B0 / B1 / P from the ctrl_mode column (the controller-driven system is called P)."""
    mode = row["ctrl_mode"]
    return mode if mode in ("B0", "B1") else "P"


def group(rows: list[dict[str, str]], key, metric: str) -> dict:
    """{key(row): list of the metric's values}, skipping rows where the metric is empty."""
    values: dict = {}
    for row in rows:
        if row.get(metric, "") == "":
            continue
        values.setdefault(key(row), []).append(float(row[metric]))
    return values


def summary_rows(main: list, sweep1: list, sweep2: list) -> list[dict]:
    """One row per plotted value: figure, metric, system, x, mean, ci95, n (+ the raw values,
    which the bar charts draw as dots and the CSV leaves out)."""
    out = []

    def add(figure, metric, stats, x_name):
        for (system, x), values in sorted(stats.items()):
            mean, ci, n = mean_ci(values)
            out.append({"figure": figure, "metric": metric, "system": system, x_name: x,
                        "mean": round(mean, 3), "ci95": round(ci, 3), "n": n,
                        "values": values})

    by_size = lambda r: (system_of(r), int(r["sensors"]))
    by_interval = lambda r: (system_of(r), int(float(r["publish_interval_s"])))
    by_clients = lambda r: ("P", int(r["clients"]))

    moving = [r for r in main if system_of(r) != "B0"]
    add("main_pdr", "pdr", group(main, by_size, "pdr"), "x")
    add("main_gap", "gap_mig_max_ms", group(moving, by_size, "gap_mig_max_ms"), "x")
    add("main_failovers", "failovers", group(moving, by_size, "failovers"), "x")
    add("main_energy", "tx_ms_avg", group(main, by_size, "tx_ms_avg"), "x")
    add("s1_gap", "gap_mig_max_ms", group(sweep1, by_interval, "gap_mig_max_ms"), "x")
    add("s1_loss", "loss_mig", group(sweep1, by_interval, "loss_mig"), "x")
    for metric in ("precopy_ms", "downtime_ms", "handover_ms"):
        add("s2_times", metric, group(sweep2, by_clients, metric), "x")
    add("s2_snapshot", "snapshot_bytes", group(sweep2, by_clients, "snapshot_bytes"), "x")
    return out


def series(rows: list[dict], figure: str, metric: str, system: str):
    """xs, means, cis of one line/bar series from the summary rows."""
    picked = picked_rows(rows, figure, metric, system)
    return ([r["x"] for r in picked], [r["mean"] for r in picked], [r["ci95"] for r in picked])


def picked_rows(rows: list[dict], figure: str, metric: str, system: str) -> list[dict]:
    picked = [r for r in rows if r["figure"] == figure and r["metric"] == metric
              and r["system"] == system]
    return sorted(picked, key=lambda r: r["x"])


def clipped_yerr(means: list[float], cis: list[float], low: float, high: float):
    """Asymmetric error bars that stop at the physical limits (no PDR > 100%, no negative
    counts). The t interval itself is symmetric; with 3 reps and one outlier it crosses them."""
    below = [min(ci, m - low) for m, ci in zip(means, cis)]
    above = [min(ci, high - m) for m, ci in zip(means, cis)]
    return [below, above]


# --- drawing (host only) ---------------------------------------------------------------------

def bars(plt, rows, figure, metric, systems, ylabel, title, path, scale=1.0,
         high=math.inf, ylim=None):
    """Grouped bars: x = network size, one bar per system, CI as error bars (clipped to
    [0, high]) and every single run as a black dot on top."""
    fig, ax = plt.subplots(figsize=(6, 3.8))
    width = 0.8 / len(systems)
    sizes = sorted({r["x"] for r in rows if r["figure"] == figure})
    for i, system in enumerate(systems):
        picked = picked_rows(rows, figure, metric, system)
        pos = [sizes.index(r["x"]) + (i - (len(systems) - 1) / 2) * width for r in picked]
        means = [r["mean"] * scale for r in picked]
        cis = [r["ci95"] * scale for r in picked]
        ax.bar(pos, means, width, yerr=clipped_yerr(means, cis, 0.0, high), capsize=4,
               label=SYSTEM_NAMES[system], color=SYSTEM_COLORS[system])
        for x, r in zip(pos, picked):
            ax.scatter([x] * len(r["values"]), [v * scale for v in r["values"]], s=12,
                       color="black", zorder=3)
    ax.set_xticks(range(len(sizes)), [f"{s} motes" for s in sizes])
    if ylim:
        ax.set_ylim(*ylim)
    finish(ax, ylabel, title)
    ax.scatter([], [], s=12, color="black", label="single run")
    if ylim:   # the bars fill the plot: legend below the axes
        ax.legend(fontsize=8, loc="upper center", bbox_to_anchor=(0.5, -0.1), ncol=4)
    else:
        ax.legend(fontsize=8, loc="upper left")
    return save(plt, fig, path, ax)


def lines(plt, rows, figure, metric, systems, xlabel, ylabel, title, path, scale=1.0):
    """One line per system against a numeric x, CI as error bars."""
    fig, ax = plt.subplots(figsize=(6, 3.8))
    for system in systems:
        xs, means, cis = series(rows, figure, metric, system)
        ax.errorbar(xs, [m * scale for m in means], yerr=[c * scale for c in cis], marker="o",
                    capsize=4, label=SYSTEM_NAMES[system], color=SYSTEM_COLORS[system])
    ax.set_xlabel(xlabel)
    finish(ax, ylabel, title)
    return save(plt, fig, path, ax)


def finish(ax, ylabel, title):
    ax.set_ylabel(ylabel)
    ax.set_title(title, fontsize=11)
    ax.grid(axis="y", alpha=0.3)
    ax.legend(fontsize=8)


def save(plt, fig, path, ax=None):
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def draw(rows: list[dict], out: str) -> list[str]:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    p = lambda name: os.path.join(out, name)
    written = [
        bars(plt, rows, "main_pdr", "pdr", ["B0", "B1", "P"], "PDR (%)",
             "Packet delivery ratio (mean ± 95% CI, 3 reps)", p("main_pdr.png"),
             high=100.0, ylim=(80, 101)),
        bars(plt, rows, "main_gap", "gap_mig_max_ms", ["B1", "P"], "longest gap (s)",
             "Longest delivery gap around the move", p("main_gap.png"), scale=1 / 1000),
        bars(plt, rows, "main_failovers", "failovers", ["B1", "P"], "failovers per run",
             "Sensor failovers (reconnects to another broker)", p("main_failovers.png")),
        bars(plt, rows, "main_energy", "tx_ms_avg", ["B0", "B1", "P"],
             "radio TX time per sensor (ms)", "Sensor energy: radio TX time over the run",
             p("main_energy.png")),
        lines(plt, rows, "s1_gap", "gap_mig_max_ms", ["B1", "P"], "publish interval (s)",
              "longest gap (s)", "Sweep 1: longest gap vs publish interval (25 motes)",
              p("s1_gap.png"), scale=1 / 1000),
        lines(plt, rows, "s1_loss", "loss_mig", ["B1", "P"], "publish interval (s)",
              "lost PUBLISHes in ±10 s", "Sweep 1: losses around the move (25 motes)",
              p("s1_loss.png")),
    ]

    fig, ax = plt.subplots(figsize=(6, 3.8))
    for metric, label in (("precopy_ms", "pre-copy"), ("downtime_ms", "downtime (frozen)"),
                          ("handover_ms", "handover (total)")):
        xs, means, cis = series(rows, "s2_times", metric, "P")
        ax.errorbar(xs, means, yerr=cis, marker="o", capsize=4, label=label)
    ax.set_xscale("log")
    ax.set_xlabel("clients in the migrated state (log)")
    finish(ax, "time (ms)", "Sweep 2: migration phases vs state size")
    written.append(save(plt, fig, p("s2_times.png")))

    xs, means, cis = series(rows, "s2_snapshot", "snapshot_bytes", "P")
    fig, ax = plt.subplots(figsize=(6, 3.8))
    ax.errorbar(xs, [m / 1024 for m in means], yerr=[c / 1024 for c in cis], marker="o",
                capsize=4, color=SYSTEM_COLORS["P"], label=SYSTEM_NAMES["P"])
    ax.set_xlabel("clients in the migrated state")
    finish(ax, "snapshot (KB)", "Sweep 2: snapshot size vs state size")
    written.append(save(plt, fig, p("s2_snapshot.png")))
    return written


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--results", default="experiments/results")
    ap.add_argument("--out", default="docs/figures")
    args = ap.parse_args(argv)

    main_rows = read_csv(os.path.join(args.results, "main", "all_runs.csv"))
    sweep1 = read_csv(os.path.join(args.results, "sweep1", "all_runs.csv"))
    sweep2 = read_csv(os.path.join(args.results, "sweep2", "state_sweep_all.csv"))
    rows = summary_rows([r for r in main_rows if r["ok"] == "1"],
                        [r for r in sweep1 if r["ok"] == "1"], sweep2)

    os.makedirs(args.out, exist_ok=True)
    table = os.path.join(args.out, "summary_table.csv")
    with open(table, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["figure", "metric", "system", "x", "mean", "ci95", "n"],
                                extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    for path in [table] + draw(rows, args.out):
        print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
