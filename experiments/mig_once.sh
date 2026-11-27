#!/usr/bin/env bash
# One live migration by hand, without the controller (plan Sat 28 M4 preparation, #D19):
#   P0 baseline -> POST /migrate SRC -> DST (all clients) -> P1 after.
# Runs on a stack that is already up (experiments/run.sh with LOAD=mig_once), every sensor on SRC.
# Phase marks go to logs/runner.log (SPEC §8, node `mig`) with the Cooja time (sim_us).
set -euo pipefail
cd "$(dirname "$0")/.."

P0=${P0:-60}; P1=${P1:-60}; SRC=${SRC:-fd01::10}; DST=${DST:-fd01::11}
LOG=logs/runner.log

mark() {   # mark <event> [key=value ...]
  local sim_us
  sim_us=$(tail -n 50 logs/motes.log | awk '$1 ~ /^[0-9]+$/ {t=$1} END {print t+0}')
  echo "$(date +%s%3N) runner mig $1 - sim_us=$sim_us ${*:2}" | tee -a "$LOG"
}

mark p0_baseline duration_s="$P0"
sleep "$P0"

mark migrate src="$SRC" dst="$DST"
docker exec subscriber python -c "
import json, sys, urllib.request
body = json.dumps({'dst': '$DST', 'clients': 'all'}).encode()
req = urllib.request.Request('http://[$SRC]:8000/migrate', data=body, method='POST')
resp = json.load(urllib.request.urlopen(req, timeout=5))
print(resp)
sys.exit(0 if resp.get('accepted') else 1)"
sleep "$P1"
mark end
