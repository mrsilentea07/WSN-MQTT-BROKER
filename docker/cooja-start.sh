#!/usr/bin/env bash
# Container command for the cooja image (plan §2.3), runs as `user`:
#   (1) build firmware + (2) start Cooja: both done by Cooja from the .csc
#       (<commands> builds the motes, SerialSocketServer opens port 60001)
#   (3) wait for port 60001
#   (4) start tunslip6 -> tun0 with fd00::1/64
# If Cooja or tunslip6 exits, the script (and the container) exits too.
set -euo pipefail

CSC="${CSC:-/home/user/wsn-mqtt/wsn/day2-border-router/day2.csc}"
BR_DIR="${BR_DIR:-$(dirname "$CSC")/border-router}"
COOJA_GUI="${COOJA_GUI:-0}"   # 1 = GUI (development), 0 = headless, auto-starts (experiments)

# Mote output file written by the ScriptRunner in the .csc (directory must exist)
if [ -n "${MOTE_LOG:-}" ]; then mkdir -p "$(dirname "$MOTE_LOG")"; fi

# Sensor firmware mode: FULL_RECONNECT=0 MIG, 1 B1 (wsn/sensor/Makefile). It reaches make
# through the environment; object files do not depend on it, so clean the build when it changes.
SENSOR_DIR="${SENSOR_DIR:-/home/user/wsn-mqtt/wsn/sensor}"
export FULL_RECONNECT="${FULL_RECONNECT:-0}"
stamp="$SENSOR_DIR/build/.full_reconnect"
if [ "$(cat "$stamp" 2>/dev/null || true)" != "$FULL_RECONNECT" ]; then
  echo "[cooja-start] FULL_RECONNECT=$FULL_RECONNECT changed: cleaning $SENSOR_DIR/build"
  rm -rf "$SENSOR_DIR/build"
  mkdir -p "$SENSOR_DIR/build"
  echo "$FULL_RECONNECT" > "$stamp"
fi

# (1)+(2)
if [ "$COOJA_GUI" = 1 ]; then ARGS="$CSC"; else ARGS="--no-gui $CSC"; fi
echo "[cooja-start] starting Cooja: $ARGS"
/home/user/.local/bin/cooja --args="$ARGS" &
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

wait -n
echo "[cooja-start] Cooja or tunslip6 exited, stopping"
exit 1
