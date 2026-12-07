#!/usr/bin/env bash
# Container command for the cooja image (plan §2.3), runs as `user`:
#   (1) build firmware + (2) start Cooja: both done by Cooja from the .csc
#       (<commands> builds the motes, SerialSocketServer opens port 60001)
#   (3) wait for port 60001
#   (4) start tunslip6 -> tun0 with fd00::1/64
#   (5) pace packets into the WSN on tun0 (DECISIONS #D12)
# If Cooja or tunslip6 exits, the script (and the container) exits too: 0 when the
# simulation reached its duration, 1 otherwise.
set -euo pipefail

CSC="${CSC:-/home/user/wsn-mqtt/wsn/day2-border-router/day2.csc}"
BR_DIR="${BR_DIR:-$(dirname "$CSC")/border-router}"
COOJA_GUI="${COOJA_GUI:-0}"   # 1 = GUI (development), 0 = headless, auto-starts (experiments)

# Mote output file written by the ScriptRunner in the .csc (directory must exist)
if [ -n "${MOTE_LOG:-}" ]; then mkdir -p "$(dirname "$MOTE_LOG")"; fi

# Sensor firmware build options (wsn/sensor/Makefile): FULL_RECONNECT=0 MIG / 1 B1,
# PUBLISH_QOS=0/1, PUBLISH_INTERVAL_S. Cooja's make does not inherit them, so they go through stamp files
# build/.<name>; object files do not depend on them, so clean the build when one changes.
SENSOR_DIR="${SENSOR_DIR:-/home/user/wsn-mqtt/wsn/sensor}"
FULL_RECONNECT="${FULL_RECONNECT:-0}"
PUBLISH_QOS="${PUBLISH_QOS:-1}"
PUBLISH_INTERVAL_S="${PUBLISH_INTERVAL_S:-10}"
changed=""
for opt in "full_reconnect:$FULL_RECONNECT" "publish_qos:$PUBLISH_QOS" "publish_interval_s:$PUBLISH_INTERVAL_S"; do
  name="${opt%%:*}"; value="${opt#*:}"
  if [ "$(cat "$SENSOR_DIR/build/.$name" 2>/dev/null || true)" != "$value" ]; then
    changed="$changed $name=$value"
  fi
done
if [ -n "$changed" ]; then
  echo "[cooja-start] build options changed:$changed — cleaning $SENSOR_DIR/build"
  rm -rf "$SENSOR_DIR/build"
  mkdir -p "$SENSOR_DIR/build"
  echo "$FULL_RECONNECT" > "$SENSOR_DIR/build/.full_reconnect"
  echo "$PUBLISH_QOS" > "$SENSOR_DIR/build/.publish_qos"
  echo "$PUBLISH_INTERVAL_S" > "$SENSOR_DIR/build/.publish_interval_s"
fi

# (1)+(2)
if [ "$COOJA_GUI" = 1 ]; then ARGS="$CSC"; else ARGS="--no-gui $CSC"; fi
echo "[cooja-start] starting Cooja: $ARGS"
# gradlew directly, not the image's ~/.local/bin/cooja wrapper: the wrapper always exits 0,
# so a Cooja crash looked like a normal end (#D16).
/home/user/contiki-ng/tools/cooja/gradlew --no-watch-fs --parallel --build-cache \
  -p /home/user/contiki-ng/tools/cooja run --args="$ARGS" &
COOJA_PID=$!

# (3)
echo "[cooja-start] waiting for SerialSocketServer on 127.0.0.1:60001"
until (exec 3<>/dev/tcp/127.0.0.1/60001) 2>/dev/null; do
  kill -0 "$COOJA_PID" 2>/dev/null || { echo "[cooja-start] Cooja exited"; exit 1; }
  sleep 1
done

# (4)
echo "[cooja-start] port 60001 open, starting tunslip6"
# TUNSLIP6_FLAGS: extra tunslip6 options; compose sets -v1 (DECISIONS #D8). Others: -v5 = hex dump
make -C "$BR_DIR" TARGET=cooja connect-router-cooja PREFIX="${TUNSLIP6_FLAGS:-} fd00::1/64" &
TUN_PID=$!

# (5) Two packets that reach the border router back to back over SLIP collide in its buffer:
# the first is lost and the second is delivered twice (DECISIONS #D12). netem slot lets at
# most one packet per TUN_PACE_MS slot into tun0, from all senders together. 0 = off.
TUN_PACE_MS="${TUN_PACE_MS:-20}"
if [ "$TUN_PACE_MS" != 0 ]; then
  for _ in $(seq 1 30); do ip link show tun0 >/dev/null 2>&1 && break; sleep 1; done
  if sudo -n tc qdisc replace dev tun0 root netem slot "${TUN_PACE_MS}ms" "${TUN_PACE_MS}ms" packets 1; then
    echo "[cooja-start] tun0 pacing: 1 packet per ${TUN_PACE_MS} ms"
  else
    echo "[cooja-start] WARNING: tun0 pacing not set"
  fi
fi

# A .csc with a duration (wsn/tools/gen_topology.py --duration) ends with Cooja exiting 0
# ("TEST OK"); tunslip6 then loses its socket. That is a normal end: exit 0. Anything else
# (Cooja fails, or tunslip6 dies while Cooja runs) is an error.
set +e
wait -n -p FIRST "$COOJA_PID" "$TUN_PID"
rc=$?
if [ "$FIRST" = "$TUN_PID" ]; then
  # tunslip6 may notice the closed socket before the JVM has fully exited: give Cooja 10 s.
  for _ in $(seq 1 20); do kill -0 "$COOJA_PID" 2>/dev/null || break; sleep 0.5; done
  if kill -0 "$COOJA_PID" 2>/dev/null; then
    echo "[cooja-start] tunslip6 exited (rc=$rc) while Cooja runs, stopping"
    exit 1
  fi
  wait "$COOJA_PID"
  rc=$?
fi
if [ "$rc" = 0 ]; then
  echo "[cooja-start] simulation finished (duration reached)"
  kill "$TUN_PID" 2>/dev/null
  exit 0
fi
echo "[cooja-start] Cooja exited (rc=$rc), stopping"
exit 1
