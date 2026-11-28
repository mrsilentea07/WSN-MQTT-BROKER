#!/usr/bin/env bash
# M4 (plan Sat 28 Nov): migration decided by the controller (CTRL_MODE=MIG), not by hand.
# Runs on a stack that is already up (experiments/run.sh with LOAD=m4_ctrl), every sensor on fog-a.
#   P0 baseline   no load
#   P1 stress     CPU stress STRESS (of one core) inside fog-a: cpu_pct > HIGH, so the controller
#                 should POST /migrate fog-a -> fog-b by itself. fog-a stays busy after the
#                 migration (it has no clients any more -> controller logs no_clients, no ping-pong)
#   P2 recovery   stress over
# CPU stress and not open-loop load on purpose: the open-loop clients do not follow GWINFO, so a
# migration of "all" would move them too and they would keep sending to fog-a (Mon 30 topic).
# Phase marks go to logs/runner.log (SPEC §8, node `m4`) with the Cooja time (sim_us).
set -euo pipefail
cd "$(dirname "$0")/.."

P0=${P0:-60}; P1=${P1:-180}; P2=${P2:-60}; STRESS=${STRESS:-0.85}
LOG=logs/runner.log

mark() {   # mark <event> [key=value ...]
  local sim_us
  sim_us=$(tail -n 50 logs/motes.log | awk '$1 ~ /^[0-9]+$/ {t=$1} END {print t+0}')
  echo "$(date +%s%3N) runner m4 $1 - sim_us=$sim_us ${*:2}" | tee -a "$LOG"
}

mark p0_baseline duration_s="$P0"
sleep "$P0"

mark p1_stress stress="$STRESS" duration_s="$P1"
docker exec -d fog-a sh -c "python -m loadgen.stress --load $STRESS --duration $P1 > /tmp/stress.log 2>&1"
sleep "$P1"

mark p2_recovery duration_s="$P2"
sleep "$P2"
mark end

# The run counts as done only if the controller really asked for a migration and it was accepted.
grep -q "migrate_req .*accepted=1" logs/controller.log || { echo "no accepted migrate_req" >&2; exit 1; }
