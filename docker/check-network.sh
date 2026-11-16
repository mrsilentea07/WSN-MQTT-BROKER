#!/usr/bin/env bash
# Network checks 3-5 (plan §2.5) against the running compose stack:
#   0. cooja becomes healthy (tunslip6 up + simulation running)
#   3. fog-a pings tun0, the border router and motes 2-3
#   4. motes 2-3 (wsn/sensor) reach the broker on fog-a: CONNECT/CONNACK and
#      REGISTER/REGACK, i.e. the MQTT-SN client reaches state ACTIVE
# Usage (from the repo root):
#   docker compose -f docker/compose.yaml up -d --build && ./docker/check-network.sh
set -uo pipefail
REPO="$(cd "$(dirname "$0")/.." && pwd)"
MOTE_LOG="$REPO/logs/motes.log"
MOTES=(2 3)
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

echo "== 3. ping from fog-a"
for a in fd00::1 fd00::201:1:1:1; do
  wait_for 30 "fog-a -> $a" docker exec fog-a ping6 -c1 -W2 "$a"
done
for n in "${MOTES[@]}"; do
  a="fd00::20$n:$n:$n:$n"
  wait_for 90 "fog-a -> $a (mote $n, RPL)" docker exec fog-a ping6 -c1 -W2 "$a"
done

echo "== 4. MQTT-SN sensor <-> broker"
for n in "${MOTES[@]}"; do
  src="src=\[fd00::20$n:$n:$n:$n\]:1884"
  wait_for 60 "broker fog-a rx CONNECT from mote $n" \
    sh -c "docker logs fog-a 2>&1 | grep -q 'rx - type=CONNECT $src'"
  wait_for 30 "mote $n got CONNACK (rc=0)" \
    grep -q "sensor n$n connack - rc=0" "$MOTE_LOG"
  wait_for 30 "broker fog-a rx REGISTER from mote $n" \
    sh -c "docker logs fog-a 2>&1 | grep -q 'rx - type=REGISTER $src'"
  wait_for 30 "mote $n got REGACK and is ACTIVE" \
    grep -q "sensor n$n state - from=REGISTERING to=ACTIVE" "$MOTE_LOG"
done

echo
if ((fail)); then echo "RESULT: FAIL"; exit 1; fi
grep -h 'regack' "$MOTE_LOG" | tail -2 | sed 's/^/  last: /'
echo "RESULT: PASS"
