#!/usr/bin/env bash
# Migration time as a function of the state size (plan Tue 1 Dec person B, Sweep 2 on Sat 5 Dec).
# Runs on a stack that is already up (experiments/run.sh with LOAD=state_sweep), every sensor on
# fog-a. For every point "K:T" of POINTS:
#   1. K pseudo-clients with T topics each (loadgen/stateload.py, in the loadgen container) connect
#      to the broker that holds the sensors now, and stay idle (PINGREQ every 60 s)
#   2. after sl_ready + SETTLE_S: POST /migrate of all clients to the other fog node
#   3. wait for mig_done on the source (forward ends after FWD_QUIET_S of quiet, ~15 s)
#   4. the pseudo-clients DISCONNECT (stop file), the next point migrates back
# The sensors move with every point, so they are part of the state too (~K + SENSORS clients).
# Phase marks go to logs/runner.log (SPEC §8, node `sweep`); analysis/state_sweep.py makes the
# table from them and from the agent's mig_phase / mig_done lines.
set -euo pipefail
cd "$(dirname "$0")/.."

POINTS=${POINTS:-"0:0 50:1 100:1 200:1 100:10 100:20"}
SETTLE_S=${SETTLE_S:-10}; MIG_TIMEOUT_S=${MIG_TIMEOUT_S:-180}
LOG=logs/runner.log
declare -A NAME=([fd01::10]=fog-a [fd01::11]=fog-b)

mark() {   # mark <event> [key=value ...]
  local sim_us
  sim_us=$(tail -n 50 logs/motes.log | awk '$1 ~ /^[0-9]+$/ {t=$1} END {print t+0}')
  echo "$(date +%s%3N) runner sweep $1 - sim_us=$sim_us ${*:2}" | tee -a "$LOG"
}

migrate() {   # migrate <src> <dst> -> prints mig_id, fails if not accepted
  docker exec subscriber python -c "
import json, sys, urllib.request
body = json.dumps({'dst': '$2', 'clients': 'all'}).encode()
req = urllib.request.Request('http://[$1]:8000/migrate', data=body, method='POST')
resp = json.load(urllib.request.urlopen(req, timeout=10))
print(resp.get('mig_id', ''))
sys.exit(0 if resp.get('accepted') else 1)"
}

wait_for() {   # wait_for <timeout_s> <command...>: poll every second until the command succeeds
  local end=$(( $(date +%s) + $1 )); shift
  until "$@"; do
    [ "$(date +%s)" -lt "$end" ] || return 1
    sleep 1
  done
}

count() {     # count <event>: lines of logs/loadgen.log with that event (0 if none / no file)
  local n; n=$(grep -c -- " $1 " logs/loadgen.log 2>/dev/null) || true; echo "${n:-0}"
}
more_than() { [ "$(count "$1")" -gt "$2" ]; }
mig_logged() { docker logs "$1" 2>&1 | grep -q "mig_done - mig_id=$2"; }

src=fd01::10; dst=fd01::11
i=0
for point in $POINTS; do
  k=${point%%:*}; t=${point##*:}; i=$((i + 1))
  mark point n="$i" clients="$k" topics="$t" src="$src" dst="$dst"
  if [ "$k" -gt 0 ]; then
    before=$(count sl_ready)
    # long enough for setup + settle + migration; ends with DISCONNECT of every pseudo-client
    docker exec -d loadgen sh -c "rm -f /tmp/sl-stop-$i; python -m loadgen.stateload --broker $src \
      --clients $k --topics $t --duration 1800 --first-id $((2000 + 1000 * i)) \
      --stop-file /tmp/sl-stop-$i > /tmp/stateload-$i.out 2>&1"
    wait_for 300 more_than sl_ready "$before" || { mark point_fail n="$i" reason=setup; exit 1; }
    mark ready n="$i" "$(grep ' sl_ready ' logs/loadgen.log | tail -n 1 | grep -oE 'ok=[0-9]+ failed=[0-9]+')"
  fi
  sleep "$SETTLE_S"

  mark migrate n="$i" src="$src" dst="$dst"
  mig_id=$(migrate "$src" "$dst") || { mark point_fail n="$i" reason=not_accepted; exit 1; }
  wait_for "$MIG_TIMEOUT_S" mig_logged "${NAME[$src]}" "$mig_id" \
    || { mark point_fail n="$i" reason=mig_timeout mig_id="$mig_id"; exit 1; }
  mark mig_done n="$i" mig_id="$mig_id"

  if [ "$k" -gt 0 ]; then   # stateload ends (DISCONNECT of every pseudo-client): next point starts clean
    done_before=$(count sl_done)
    docker exec loadgen touch "/tmp/sl-stop-$i"
    wait_for 60 more_than sl_done "$done_before" || { mark point_fail n="$i" reason=no_sl_done; exit 1; }
    mark cleared n="$i"
  fi
  sleep 5
  tmp=$src; src=$dst; dst=$tmp
done
mark end points="$i"
