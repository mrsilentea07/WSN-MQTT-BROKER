#!/usr/bin/env bash
# Start the Contiki-NG/Cooja container like the `contiker` alias,
# plus a bind mount of this repo at /home/user/wsn-mqtt.
# Extra shells: docker exec -it cooja bash
set -euo pipefail
REPO="$(cd "$(dirname "$0")/.." && pwd)"
CNG_PATH="${CNG_PATH:-$HOME/contiki-ng}"

xhost +local:docker >/dev/null 2>&1 || true   # allow the container to open the Cooja window

exec docker run --rm --privileged \
  --sysctl net.ipv6.conf.all.disable_ipv6=0 \
  --mount type=bind,source="$CNG_PATH",destination=/home/user/contiki-ng \
  --mount type=bind,source="$REPO",destination=/home/user/wsn-mqtt \
  -e DISPLAY="$DISPLAY" \
  -e LOCAL_USER_ID="$(id -u)" -e LOCAL_GROUP_ID="$(id -g)" -e LOCAL_GROUP_NAME="$(id -gn)" \
  -v /tmp/.X11-unix:/tmp/.X11-unix -v /dev/bus/usb:/dev/bus/usb \
  --name cooja -ti contiker/contiki-ng "$@"
