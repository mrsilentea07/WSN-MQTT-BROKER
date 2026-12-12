#!/usr/bin/env bash
# Network checks 3-5 (plan §2.5) against the running compose stack:
#   0. cooja becomes healthy (tunslip6 up + simulation running)
#   3. fog-a pings tun0, the border router and every sensor mote
#   4. every sensor (wsn/sensor) reaches the broker on fog-a: CONNECT/CONNACK and
#      REGISTER/REGACK, i.e. the MQTT-SN client reaches state ACTIVE
#   M2. every sensor gets a PUBACK and its data reaches the subscriber
# The sensor motes are found in logs/motes.log ("sensor nN boot"), so any .csc works.
# Usage (from the repo root):
#   docker compose -f docker/compose.yaml up -d --build && ./docker/check-network.sh
set -uo pipefail
REPO="$(cd "$(dirname "$0")/.." && pwd)"
MOTE_LOG="$REPO/logs/motes.log"
SUB_LOG="$REPO/logs/subscriber.log"
fail=0

pass() { printf '  \e[32mPASS\e[0m %s\n' "$*"; }
bad()  { printf '  \e[31mFAIL\e[0m %s\n' "$*"; fail=1; }

# wait_for <seconds> <description> <command...>: retry the command every 2 s
wait_for() {
  local secs=$1 what=$2; shift 2
  local end=$((SECONDS + secs))
  until "$@" >/dev/null 2>&1; do
    if ((SECONDS >= end)); then bad "$what (timeout ${secs}s)"; return 1; fi
    sleep 2
  done
  pass "$what"
}

echo "== 0. cooja healthy"
wait_for 300 "cooja is healthy" \
  sh -c '[ "$(docker inspect -f "{{.State.Health.Status}}" cooja)" = healthy ]' || exit 1
for c in fog-a fog-b subscriber; do
  [ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null)" = true ] \
    && pass "$c running" || bad "$c running"
done

wait_for 60 "sensor motes booted" grep -q "sensor n[0-9]* boot" "$MOTE_LOG" || exit 1
sleep 2
mapfile -t MOTES < <(grep -o "sensor n[0-9]* boot" "$MOTE_LOG" | grep -o "[0-9]\+" | sort -nu)
echo "  sensor motes: ${MOTES[*]}"

# Cooja mote N has address fd00::20N:N:N:N with N in hex (SPEC §2); an emulated Z1 mote has
# fd00::c30c:0:0:N (wsn/tools/gen_topology.py). The platform comes from the .csc in $CSC.
CSC_HOST="$REPO/${CSC:-}"; CSC_HOST="${CSC_HOST/\/home\/user\/wsn-mqtt\//}"
if [ -n "${CSC:-}" ] && grep -q Z1MoteType "$CSC_HOST" 2>/dev/null; then
  addr() { printf 'fd00::c30c:0:0:%x\n' "$1"; }
else
  addr() { local h; h=$(printf '%x' "$1"); echo "fd00::20$h:$h:$h:$h"; }
fi

echo "== 3. ping from fog-a"
for a in fd00::1 fd00::201:1:1:1; do
  wait_for 30 "fog-a -> $a" docker exec fog-a ping6 -c1 -W2 "$a"
done
for n in "${MOTES[@]}"; do
  a=$(addr "$n")
  wait_for 90 "fog-a -> $a (mote $n, RPL)" docker exec fog-a ping6 -c1 -W2 "$a"
done

echo "== 4. MQTT-SN sensor <-> broker"
for n in "${MOTES[@]}"; do
  src="src=\[$(addr "$n")\]:1884"
  wait_for 60 "broker fog-a rx CONNECT from mote $n" \
    sh -c "docker logs fog-a 2>&1 | grep -q 'rx - type=CONNECT $src'"
  wait_for 30 "mote $n got CONNACK (rc=0)" \
    grep -q "sensor n$n connack - rc=0" "$MOTE_LOG"
  wait_for 30 "broker fog-a rx REGISTER from mote $n" \
    sh -c "docker logs fog-a 2>&1 | grep -q 'rx - type=REGISTER $src'"
  wait_for 30 "mote $n got REGACK and is ACTIVE" \
    grep -q "sensor n$n state - from=REGISTERING to=ACTIVE" "$MOTE_LOG"
done

echo "== M2. sensor -> fog-a -> subscriber"
# subscriber.log is appended across runs: only look after its last "start" line
this_run() { awk '/ subscriber subscriber start /{n=NR} {l[NR]=$0} END{for(i=n;i<=NR;i++) print l[i]}' "$SUB_LOG"; }
for n in "${MOTES[@]}"; do
  wait_for 60 "mote $n got PUBACK (rc=0)" \
    grep -qE "sensor n$n puback [0-9]+ rtt_ms=[0-9]+ rc=0" "$MOTE_LOG"
  wait_for 30 "subscriber recv from n$n" \
    sh -c "$(declare -f this_run); SUB_LOG='$SUB_LOG'; this_run | grep -q ' recv [0-9]* node=n$n '"
done

echo
if ((fail)); then echo "RESULT: FAIL"; exit 1; fi
for n in "${MOTES[@]}"; do
  grep -oE "sensor n$n puback [0-9]+ rtt_ms=[0-9]+" "$MOTE_LOG" | tail -1 | sed 's/^/  last: /'
done
echo "RESULT: PASS"
