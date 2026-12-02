#!/usr/bin/env bash
# M4 (plan Sat 28 Nov): migration decided by the controller, not by hand. Same phases for every
# system (plan Mon 30 Nov): CTRL_MODE=B0 (controller only logs), B1 (POST /redirect, sensors built
# with FULL_RECONNECT=1) or MIG (POST /migrate).
# Runs on a stack that is already up (experiments/run.sh with LOAD=m4_ctrl), every sensor on fog-a.
#   P0 baseline   no load
#   P1 stress     CPU stress STRESS (of one core) inside fog-a: cpu_pct > HIGH, so the controller
#                 should POST /migrate fog-a -> fog-b by itself. fog-a stays busy after the
#                 migration (it has no clients any more -> controller logs no_clients, no ping-pong)
#   P2 recovery   stress over
#   STRESS_B      optional: constant CPU stress in fog-b for the whole run (e.g. 0.3: below LOW, but
#                 not the least loaded node), used with a third fog node to see the controller pick fog-c
# CPU stress and not open-loop load on purpose: the open-loop clients do not follow GWINFO, so a
# migration of "all" would move them too and they would keep sending to fog-a (Mon 30 topic).
# Phase marks go to logs/runner.log (SPEC §8, node `m4`) with the Cooja time (sim_us).
set -euo pipefail
cd "$(dirname "$0")/.."

P0=${P0:-60}; P1=${P1:-180}; P2=${P2:-60}; STRESS=${STRESS:-0.85}; STRESS_B=${STRESS_B:-}
LOG=logs/runner.log

mark() {   # mark <event> [key=value ...]
  local sim_us
  sim_us=$(tail -n 50 logs/motes.log | awk '$1 ~ /^[0-9]+$/ {t=$1} END {print t+0}')
  echo "$(date +%s%3N) runner m4 $1 - sim_us=$sim_us ${*:2}" | tee -a "$LOG"
}

if [ -n "$STRESS_B" ]; then
  docker exec -d fog-b sh -c "python -m loadgen.stress --load $STRESS_B --duration $((P0 + P1 + P2)) > /tmp/stress.log 2>&1"
fi
mark p0_baseline duration_s="$P0" stress_b="${STRESS_B:-0}"
sleep "$P0"

mark p1_stress stress="$STRESS" duration_s="$P1"
docker exec -d fog-a sh -c "python -m loadgen.stress --load $STRESS --duration $P1 > /tmp/stress.log 2>&1"
sleep "$P1"

mark p2_recovery duration_s="$P2"
sleep "$P2"
mark end

# The run counts as done only if the controller decided, and (B1/MIG) the source accepted it.
case "${CTRL_MODE:-B0}" in
  MIG) want="migrate_req .*accepted=1" ;;
  B1)  want="redirect_req .*accepted=1" ;;
  *)   want="decide .*action=none" ;;
esac
grep -q "$want" logs/controller.log || { echo "no '$want' in controller.log" >&2; exit 1; }
