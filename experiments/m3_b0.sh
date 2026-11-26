#!/usr/bin/env bash
# M3 (plan Wed 25): whole system, no migration (controller in B0 = log only).
# Needs the stack up with a topology, e.g.
#   CSC=/home/user/wsn-mqtt/wsn/sim/gen/n25-s1.csc docker compose -f docker/compose.yaml up -d --build
# and every mote ACTIVE on fog-a. Phases (seconds, change with env vars):
#   P0 baseline      motes only
#   P1 load          proc_cost_ms=COST on fog-a + open-loop RATE msg/s (≈ 75% CPU)
#   P2 overload      P1 + CPU stress STRESS (of one core) inside fog-a
#   P3 recovery      stress and open-loop stopped, cost back to 0
# Each phase start is logged as a `runner` line (SPEC §8) with the Cooja sim time (sim_us),
# so mote log lines can be split by phase: logs/m3_runner.log
set -euo pipefail
cd "$(dirname "$0")/.."

P0=${P0:-120}; P1=${P1:-180}; P2=${P2:-120}; P3=${P3:-180}
COST=${COST:-8}; RATE=${RATE:-90}; CLIENTS=${CLIENTS:-20}; STRESS=${STRESS:-0.5}
LOG=logs/m3_runner.log

mark() {   # mark <event> [key=value ...]
  local sim_us
  sim_us=$(tail -n 50 logs/motes.log | awk '$1 ~ /^[0-9]+$/ {t=$1} END {print t+0}')
  echo "$(date +%s%3N) runner m3 $1 - sim_us=$sim_us ${*:2}" | tee -a "$LOG"
}
set_cost() { docker exec subscriber python -m fog.watch --set "$1" fd01::10 >/dev/null; }

: > "$LOG"
mark p0_baseline duration_s="$P0"
sleep "$P0"

mark p1_load cost_ms="$COST" rate="$RATE" clients="$CLIENTS"
set_cost "$COST"
docker exec -d loadgen sh -c "python -m loadgen.openloop --broker fd01::10 --clients $CLIENTS \
  --rate $RATE --duration $((P1 + P2)) > /app/logs/loadgen.log 2>&1"
sleep "$P1"

mark p2_overload stress="$STRESS"
docker exec -d fog-a sh -c "python -m loadgen.stress --load $STRESS --duration $P2 > /tmp/stress.log 2>&1"
sleep "$P2"

mark p3_recovery
set_cost 0
sleep "$P3"
mark end
