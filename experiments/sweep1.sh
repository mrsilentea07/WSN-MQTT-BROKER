#!/usr/bin/env bash
# Sweep 1 (plan Fri 4 Dec): publish interval 30/10/2 s x systems B1 and P (ctrl) x 3 repetitions = 18 runs
# of the M4 scenario with 25 sensors (scenarios s1-<system>-i<interval>.env). Same loop as main_table.sh.
#
#   experiments/sweep1.sh                  # all 18 runs (~1h50)
#   REPS=1 INTERVALS=2 experiments/sweep1.sh   # pilot
#
#   REPS (default 3), INTERVALS (default "30 10 2"), SYSTEMS (default "b1 ctrl"),
#   RESULTS (default experiments/results/sweep1) -> <RESULTS>/summary.txt and <RESULTS>/all_runs.csv
set -uo pipefail
cd "$(dirname "$0")/.."

REPS=${REPS:-3}; INTERVALS=${INTERVALS:-"30 10 2"}; SYSTEMS=${SYSTEMS:-"b1 ctrl"}
# PLATFORM=z1 (see run.sh): same runs on Z1 sensors, results by default in experiments/results/z1/sweep1
if [ "${PLATFORM:-cooja}" = cooja ]; then DEFAULT_RESULTS=experiments/results/sweep1; else DEFAULT_RESULTS=experiments/results/$PLATFORM/sweep1; fi
export RESULTS=${RESULTS:-$DEFAULT_RESULTS}
SUMMARY=$RESULTS/summary.txt
mkdir -p "$RESULTS"

for i in $INTERVALS; do for s in $SYSTEMS; do
  [ -f "experiments/scenarios/s1-$s-i$i.env" ] || { echo "missing scenario s1-$s-i$i.env" >&2; exit 2; }
done; done

echo "$(date '+%F %T') start reps=$REPS intervals=\"$INTERVALS\" systems=\"$SYSTEMS\" commit=$(git rev-parse --short HEAD)" | tee -a "$SUMMARY"
for rep in $(seq 1 "$REPS"); do
  for i in $INTERVALS; do
    for sys in $SYSTEMS; do
      t0=$(date +%s)
      if bash experiments/run.sh "experiments/scenarios/s1-$sys-i$i.env"; then res=OK; else res=FAIL; fi
      echo "$(date '+%F %T') rep=$rep system=$sys interval=$i $res $(( $(date +%s) - t0 ))s" | tee -a "$SUMMARY"
    done
  done
done
echo "$(date '+%F %T') done" | tee -a "$SUMMARY"

python3 -m analysis.collect "$RESULTS"
