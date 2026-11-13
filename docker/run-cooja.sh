#!/usr/bin/env bash
# Start the cooja container (image wsn-mqtt-cooja, see docker/cooja.Dockerfile).
# Default: Cooja GUI with $CSC loaded, tunslip6 starts automatically (docker/cooja-start.sh).
#   ./docker/run-cooja.sh                  # GUI, day2.csc
#   COOJA_GUI=0 ./docker/run-cooja.sh      # headless, simulation auto-starts
#   ./docker/run-cooja.sh bash             # plain shell, nothing started
# Extra shells: docker exec -it cooja bash
set -euo pipefail
REPO="$(cd "$(dirname "$0")/.." && pwd)"
CNG_PATH="${CNG_PATH:-$HOME/contiki-ng}"
COOJA_GUI="${COOJA_GUI:-1}"
CSC="${CSC:-/home/user/wsn-mqtt/wsn/day2-border-router/day2.csc}"

xhost +local:docker >/dev/null 2>&1 || true   # allow the container to open the Cooja window

exec docker run --rm --privileged \
  --sysctl net.ipv6.conf.all.disable_ipv6=0 \
  --sysctl net.ipv6.conf.all.forwarding=1 \
  --mount type=bind,source="$CNG_PATH",destination=/home/user/contiki-ng \
  --mount type=bind,source="$REPO",destination=/home/user/wsn-mqtt \
  -v cooja-gradle:/home/user/.gradle \
  -e COOJA_GUI="$COOJA_GUI" -e CSC="$CSC" \
  -e DISPLAY="$DISPLAY" -v /tmp/.X11-unix:/tmp/.X11-unix \
  -e LOCAL_UID="$(id -u)" -e LOCAL_GID="$(id -g)" \
  --name cooja -ti wsn-mqtt-cooja "$@"
