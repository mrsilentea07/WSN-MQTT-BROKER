#!/usr/bin/env bash
# Experiment runner (plan Thu 26 Nov, person A):
#   scenario file -> compose up -> wait until every sensor is ACTIVE -> load -> collect logs -> compose down
#
#   experiments/run.sh experiments/scenarios/smoke-n10.env
#
# A scenario is a plain KEY=VALUE file (sourced by bash, so compose sees every value as an env var).
#   NAME            results folder name (default: file name without .env)
#   CSC             topology inside the cooja container, e.g. /home/user/wsn-mqtt/wsn/sim/gen/n10-s1.csc
#   SENSORS         number of sensors in that topology (the runner waits for all of them to be ACTIVE)
#   LOAD            idle (just wait DURATION_S) or the name of a script experiments/<LOAD>.sh that runs
#                   the load phases on the running stack (e.g. m3_b0); its settings come from the same file
#   DURATION_S      run length for LOAD=idle (default 300)
#   READY_TIMEOUT_S how long to wait for all sensors to be ACTIVE (default 600)
#   RESULTS         results root (default experiments/results); the main table uses experiments/results/main
#   PLATFORM        cooja (default) or z1: with z1 the runner uses the Z1 version of the same topology,
#                   .../gen/n25-s1.csc -> .../gen/z1-n25-s1.csc (wsn/tools/gen_topology.py --platform z1),
#                   so every scenario runs on emulated Z1 sensors unchanged. Usually set in the environment:
#                   PLATFORM=z1 experiments/main_table.sh
#   + any compose variable: COMPOSE_PROFILES=fog-c (3rd fog node, with NODES), CTRL_MODE, FULL_RECONNECT, PUBLISH_QOS, PROC_COST_MS, TUN_PACE_MS, ...
#
# Results: experiments/results/<NAME>/<YYYYmmdd-HHMMSS>/ (gitignored):
#   logs/*.log (motes, subscriber, controller, loadgen, runner ...), docker-<service>.log (broker and
#   agent events go to stdout), scenario.env, meta.txt (git commit, times, ready/ok).
# Logs from before the run are moved to experiments/results/_previous/<time>/, never deleted.
# The fog snapshot volumes are removed before the run, so no broker state leaks from the last run.
# Exit code: 0 = run done, 1 = sensors not ACTIVE in time or the load script failed, 2 = bad usage.
set -euo pipefail
cd "$(dirname "$0")/.."

SCEN=${1:?usage: experiments/run.sh <scenario.env>}
[ -f "$SCEN" ] || { echo "no such scenario: $SCEN" >&2; exit 2; }
set -a; . "$SCEN"; set +a
NAME=${NAME:-$(basename "$SCEN" .env)}
LOAD=${LOAD:-idle}; DURATION_S=${DURATION_S:-300}; READY_TIMEOUT_S=${READY_TIMEOUT_S:-600}
: "${CSC:?scenario must set CSC}" "${SENSORS:?scenario must set SENSORS}"
PLATFORM=${PLATFORM:-cooja}
if [ "$PLATFORM" != cooja ]; then
  case "$(basename "$CSC")" in
    "$PLATFORM"-*) ;;
    *) CSC="$(dirname "$CSC")/$PLATFORM-$(basename "$CSC")" ;;
  esac
  export CSC
fi
if [ ! -f "${CSC/#\/home\/user\/wsn-mqtt\//}" ]; then
  echo "no topology ${CSC/#\/home\/user\/wsn-mqtt\//} (make it with wsn/tools/gen_topology.py)" >&2; exit 2
fi
if [ "$LOAD" != idle ] && [ ! -f "experiments/$LOAD.sh" ]; then
  echo "LOAD=$LOAD: no experiments/$LOAD.sh" >&2; exit 2
fi

COMPOSE=(docker compose -f docker/compose.yaml)
STAMP=$(date +%Y%m%d-%H%M%S)
OUT=${RESULTS:-experiments/results}/$NAME/$STAMP
LOG=logs/runner.log
START_MS=$(date +%s%3N)
READY=0; OK=0

say() { echo "[run] $*"; }

sim_us() {   # last Cooja time (µs) seen in the mote log
  tail -n 50 logs/motes.log 2>/dev/null | awk '$1 ~ /^[0-9]+$/ {t=$1} END {print t+0}'
}

mark() {     # mark <event> [key=value ...]  -> SPEC §8 runner line
  echo "$(date +%s%3N) runner run $1 - sim_us=$(sim_us) ${*:2}" | tee -a "$LOG"
}

active_count() {   # distinct sensors that reached ACTIVE at least once
  { grep -oE "sensor n[0-9]+ state - from=[A-Z_]+ to=ACTIVE" logs/motes.log 2>/dev/null || true; } |
    awk '{print $2}' | sort -u | wc -l
}

collect() {
  mkdir -p "$OUT/logs"
  cp logs/*.log "$OUT/logs/" 2>/dev/null || true
  for svc in cooja fog-a fog-b fog-c controller subscriber loadgen; do
    docker inspect "$svc" >/dev/null 2>&1 || continue   # e.g. fog-c without its profile
    docker logs "$svc" > "$OUT/docker-$svc.log" 2>&1 || true
  done
  cp "$SCEN" "$OUT/scenario.env"
  {
    echo "scenario=$SCEN"
    echo "name=$NAME"
    echo "platform=$PLATFORM"
    echo "csc=$CSC"
    echo "commit=$(git rev-parse --short HEAD)$(git diff --quiet HEAD -- . ':!experiments/results' || echo -dirty)"
    echo "start_ms=$START_MS"
    echo "end_ms=$(date +%s%3N)"
    echo "ready=$READY"
    echo "ok=$OK"
  } > "$OUT/meta.txt"
  say "results in $OUT"
}

finish() {
  local code=$?
  trap - EXIT INT TERM
  collect
  say "compose down"
  "${COMPOSE[@]}" down >/dev/null 2>&1 || true
  exit "$code"
}

# 1. clean start: stack down, old logs kept aside, no snapshot from the previous run
say "scenario $NAME ($SCEN)"
"${COMPOSE[@]}" down >/dev/null 2>&1 || true
if compgen -G "logs/*.log" >/dev/null; then
  mkdir -p "experiments/results/_previous/$STAMP"
  mv logs/*.log "experiments/results/_previous/$STAMP/"
  say "old logs moved to experiments/results/_previous/$STAMP/"
fi
mkdir -p logs
docker volume rm -f fog-a-state fog-b-state fog-c-state >/dev/null

# 2. up (collect + down happen on any exit from here on, also Ctrl-C)
trap finish EXIT
trap 'exit 130' INT TERM
say "compose up (PLATFORM=$PLATFORM CSC=$CSC)"
"${COMPOSE[@]}" up -d --build >/dev/null 2>&1 || { say "compose up failed"; exit 1; }

# 3. wait until every sensor is ACTIVE
deadline=$(( $(date +%s) + READY_TIMEOUT_S ))
while :; do
  n=$(active_count)
  [ "$n" -ge "$SENSORS" ] && break
  if [ "$(date +%s)" -ge "$deadline" ]; then
    say "only $n/$SENSORS sensors ACTIVE after ${READY_TIMEOUT_S}s"; exit 1
  fi
  if [ "$(docker inspect -f '{{.State.Running}}' cooja 2>/dev/null)" != true ]; then
    say "cooja container is not running"; exit 1
  fi
  sleep 5
done
READY=1
: > "$LOG"
mark run_start name="$NAME" sensors="$SENSORS" load="$LOAD"
mark sync sim_ms=$(( $(sim_us) / 1000 )) wall_ms="$(date +%s%3N)"

# 4. load
mark load_start load="$LOAD"
if [ "$LOAD" = idle ]; then
  sleep "$DURATION_S"
else
  bash "experiments/$LOAD.sh" || { mark run_end ok=0; exit 1; }
fi
mark run_end ok=1
OK=1
