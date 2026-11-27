"""All runs in one table: parse every run folder and join the run.csv rows (#D20).

    python3 -m analysis.collect [experiments/results] [-o experiments/results/all_runs.csv]

A run folder is <results>/<scenario>/<YYYYmmdd-HHMMSS>/ with a meta.txt (made by experiments/run.sh).
`_previous/` (old logs moved aside by the runner) is skipped. Each folder also gets its own
nodes.csv / run.csv (analysis/parse_run.py).
"""

from __future__ import annotations

import argparse
import os
import sys

from analysis.parse_run import NODE_COLUMNS, RUN_COLUMNS, parse, write_csv


def run_dirs(results: str) -> list[str]:
    out = []
    for scen in sorted(os.listdir(results)):
        sdir = os.path.join(results, scen)
        if scen.startswith("_") or not os.path.isdir(sdir):
            continue
        for run in sorted(os.listdir(sdir)):
            rdir = os.path.join(sdir, run)
            if os.path.isfile(os.path.join(rdir, "meta.txt")):
                out.append(rdir)
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("results", nargs="?", default="experiments/results")
    ap.add_argument("-o", "--out", default=None, help="default: <results>/all_runs.csv")
    args = ap.parse_args(argv)
    rows = []
    for rdir in run_dirs(args.results):
        nodes, row = parse(rdir)
        write_csv(os.path.join(rdir, "nodes.csv"), NODE_COLUMNS, nodes)
        write_csv(os.path.join(rdir, "run.csv"), RUN_COLUMNS, [row])
        rows.append(row)
    out = args.out or os.path.join(args.results, "all_runs.csv")
    write_csv(out, RUN_COLUMNS, rows)
    print(f"{len(rows)} runs -> {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
