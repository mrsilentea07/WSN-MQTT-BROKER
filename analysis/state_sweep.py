"""Table of a state-size sweep run (experiments/state_sweep.sh): one row per migration.

    python3 -m analysis.state_sweep experiments/results/state-sweep-n10/20261202-180000

Joins the runner's `sweep` marks (point n= clients= topics=, mig_done n= mig_id=) with the source
agent's lines for that mig_id (docker-fog-*.log) and writes state_sweep.csv next to the logs:

    n, pseudo_clients, topics_per_client   the point (K, T)
    clients              clients in the migrated state (pseudo-clients + sensors)
    snapshot_bytes       SNAPSHOT frame size; sent_bytes = every precopy frame
    precopy_ms, rounds   PREPARE -> last DELTA (the sensors are still served)
    downtime_ms          FREEZE -> ACTIVATE_ACK (SPEC §9)
    handover_ms          mig_start -> activated on the source (all of the above)
    forward_ms, forward_end
"""

from __future__ import annotations

import argparse
import os
import sys

from analysis.parse_run import fields, read_lines, write_csv

COLUMNS = ["n", "pseudo_clients", "topics_per_client", "clients", "snapshot_bytes", "sent_bytes",
           "precopy_ms", "rounds", "downtime_ms", "final_ops", "handover_ms", "forward_ms",
           "forward_end"]


def points(runner_lines: list[str]) -> list[dict[str, str]]:
    """Sweep points in order, each with its K, T and (if the migration ended) mig_id."""
    by_n: dict[str, dict[str, str]] = {}
    for line in runner_lines:
        parts = line.split()
        if len(parts) < 4 or parts[1:3] != ["runner", "sweep"]:
            continue
        f = fields(line)
        if parts[3] == "point":
            by_n[f["n"]] = {"n": f["n"], "pseudo_clients": f.get("clients", ""),
                            "topics_per_client": f.get("topics", "")}
        elif parts[3] == "mig_done" and f.get("n") in by_n:
            by_n[f["n"]]["mig_id"] = f.get("mig_id", "")
    return list(by_n.values())


def agent_lines(run_dir: str) -> dict[str, list[tuple[int, str, dict[str, str]]]]:
    """mig_id -> [(wall_ms, event or phase, fields)] from the agents of every fog node."""
    out: dict[str, list[tuple[int, str, dict[str, str]]]] = {}
    for fn in sorted(os.listdir(run_dir)):
        if not (fn.startswith("docker-fog-") and fn.endswith(".log")):
            continue
        for line in read_lines(os.path.join(run_dir, fn)):
            parts = line.split()
            if len(parts) < 4 or parts[1] != "agent" or not parts[3].startswith("mig_"):
                continue
            f = fields(line)
            if "mig_id" in f:
                what = f.get("phase", parts[3]) if parts[3] == "mig_phase" else parts[3]
                out.setdefault(f["mig_id"], []).append((int(parts[0]), what, f))
    return out


def row(point: dict[str, str], lines: list[tuple[int, str, dict[str, str]]]) -> dict:
    first = {}
    for ms, what, f in lines:              # the source logs mig_start; the target logs `shadow`
        first.setdefault(what, (ms, f))
    get = lambda what, key: first.get(what, (0, {}))[1].get(key, "")
    start, act = first.get("mig_start", (None,))[0], first.get("activated", (None,))[0]
    return {
        "n": point["n"], "pseudo_clients": point["pseudo_clients"],
        "topics_per_client": point["topics_per_client"],
        "clients": get("snapshot", "clients"), "snapshot_bytes": get("snapshot", "size_bytes"),
        "sent_bytes": get("precopy_done", "sent_bytes"),
        "precopy_ms": get("precopy_done", "duration_ms"), "rounds": get("precopy_done", "rounds"),
        "downtime_ms": get("activated", "downtime_ms"), "final_ops": get("activated", "final_ops"),
        "handover_ms": act - start if start is not None and act is not None else "",
        "forward_ms": get("mig_done", "forward_ms"), "forward_end": get("mig_done", "forward_end"),
    }


def table(run_dir: str) -> list[dict]:
    runner = read_lines(os.path.join(run_dir, "logs", "runner.log"))
    agents = agent_lines(run_dir)
    return [row(p, agents.get(p.get("mig_id", ""), [])) for p in points(runner)]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("runs", nargs="+")
    args = ap.parse_args(argv)
    for run_dir in args.runs:
        rows = table(run_dir)
        write_csv(os.path.join(run_dir, "state_sweep.csv"), COLUMNS, rows)
        print(f"{run_dir}: {len(rows)} points -> state_sweep.csv")
        for r in rows:
            print("  " + " ".join(f"{k}={r[k]}" for k in COLUMNS))
    return 0


if __name__ == "__main__":
    sys.exit(main())
