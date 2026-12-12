#!/usr/bin/env bash
# Main table (plan Thu 3 Dec): 3 systems x 3 sizes x 3 repetitions = 27 runs of the M4 scenario
# (P0 60 s, P1 CPU stress in fog-a 180 s, P2 60 s), one experiments/run.sh call per run.
#
#   experiments/main_table.sh                          # all 27 runs (~3-3.5 h)
#   REPS=1 SIZES=50 experiments/main_table.sh          # pilot: one n50 run per system
#
#   REPS      repetitions (default 3)
#   SIZES     network sizes (default "10 25 50"), scenario m4-<system>-n<size>.env must exist
#   SYSTEMS   systems (default "b0 b1 ctrl"; ctrl = our migration system P)
#   RESULTS   results root (default experiments/results/main)
#
# The repetition is the outer loop: if the night breaks halfway, every finished repetition already
# covers all systems and sizes. A failed run does not stop the table; it is written as FAIL in
# <RESULTS>/summary.txt and run again later. At the end analysis.collect makes <RESULTS>/all_runs.csv.
set -uo pipefail
cd "$(dirname "$0")/.."

REPS=${REPS:-3}; SIZES=${SIZES:-"10 25 50"}; SYSTEMS=${SYSTEMS:-"b0 b1 ctrl"}
# PLATFORM=z1 (see run.sh): same runs on Z1 sensors, results by default in experiments/results/z1/main
if [ "${PLATFORM:-cooja}" = cooja ]; then DEFAULT_RESULTS=experiments/results/main; else DEFAULT_RESULTS=experiments/results/$PLATFORM/main; fi
export RESULTS=${RESULTS:-$DEFAULT_RESULTS}
SUMMARY=$RESULTS/summary.txt
mkdir -p "$RESULTS"

for scen in $(for n in $SIZES; do for s in $SYSTEMS; do echo "experiments/scenarios/m4-$s-n$n.env"; done; done); do
  [ -f "$scen" ] || { echo "missing scenario $scen" >&2; exit 2; }
done

echo "$(date '+%F %T') start reps=$REPS sizes=\"$SIZES\" systems=\"$SYSTEMS\" commit=$(git rev-parse --short HEAD)" | tee -a "$SUMMARY"
for rep in $(seq 1 "$REPS"); do
  for n in $SIZES; do
    for sys in $SYSTEMS; do
      t0=$(date +%s)
      if bash experiments/run.sh "experiments/scenarios/m4-$sys-n$n.env"; then res=OK; else res=FAIL; fi
      echo "$(date '+%F %T') rep=$rep system=$sys n=$n $res $(( $(date +%s) - t0 ))s" | tee -a "$SUMMARY"
    done
  done
done
echo "$(date '+%F %T') done" | tee -a "$SUMMARY"

python3 -m analysis.collect "$RESULTS"
