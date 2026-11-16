#!/bin/sh
# Entrypoint for fog nodes (plan §2.3): route the WSN prefix via the cooja container,
# then run the container's command (broker/agent, for now `sleep infinity`).
set -e
WSN_PREFIX="${WSN_PREFIX:-fd00::/64}"
WSN_ROUTER="${WSN_ROUTER:-fd01::2}"

ip -6 route replace "$WSN_PREFIX" via "$WSN_ROUTER"
echo "[fog-entrypoint] route $WSN_PREFIX via $WSN_ROUTER"

exec "$@"
