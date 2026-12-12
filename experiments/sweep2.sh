#!/usr/bin/env bash
# Sweep 2 (plan Sat 5 Dec): migration time vs state size, 25 motes, REPS runs of scenario s2-n25
# (each run migrates once per point of POINTS, so REPS=3 gives 3 measurements per state size).
#
#   experiments/sweep2.sh            # 3 runs
#   REPS=1 experiments/sweep2.sh     # pilot
#
#   REPS (default 3), RESULTS (default experiments/results/sweep2)
#   -> <RESULTS>/summary.txt, <RESULTS>/all_runs.csv (motes, as for the other tables) and
#      <RESULTS>/state_sweep_all.csv (one row per migration, with the run it came from)
set -uo pipefail
cd "$(dirname "$0")/.."

REPS=${REPS:-3}
# PLATFORM=z1 (see run.sh): same runs on Z1 sensors, results by default in experiments/results/z1/sweep2
if [ "${PLATFORM:-cooja}" = cooja ]; then DEFAULT_RESULTS=experiments/results/sweep2; else DEFAULT_RESULTS=experiments/results/$PLATFORM/sweep2; fi
export RESULTS=${RESULTS:-$DEFAULT_RESULTS}
SCEN=experiments/scenarios/s2-n25.env
SUMMARY=$RESULTS/summary.txt
mkdir -p "$RESULTS"

echo "$(date '+%F %T') start reps=$REPS commit=$(git rev-parse --short HEAD)" | tee -a "$SUMMARY"
for rep in $(seq 1 "$REPS"); do
  t0=$(date +%s)
  if bash experiments/run.sh "$SCEN"; then res=OK; else res=FAIL; fi
  echo "$(date '+%F %T') rep=$rep $res $(( $(date +%s) - t0 ))s" | tee -a "$SUMMARY"
done
echo "$(date '+%F %T') done" | tee -a "$SUMMARY"

python3 -m analysis.collect "$RESULTS"
python3 -m analysis.state_sweep "$RESULTS"/s2-n25/*/
python3 - "$RESULTS" <<'PY'
import csv, glob, os, sys
root = sys.argv[1]
rows = []
for path in sorted(glob.glob(os.path.join(root, "s2-n25", "*", "state_sweep.csv"))):
    with open(path) as f:
        for row in csv.DictReader(f):
            rows.append({"run": os.path.basename(os.path.dirname(path)), **row})
if rows:
    with open(os.path.join(root, "state_sweep_all.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader(); w.writerows(rows)
print(f"{len(rows)} migrations -> {root}/state_sweep_all.csv")
PY
