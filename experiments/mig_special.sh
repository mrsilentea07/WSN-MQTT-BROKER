#!/usr/bin/env bash
# Special cases of a live migration (plan Mon 30 Nov, person B). Runs on a stack that is already
# up (experiments/run.sh with LOAD=mig_special), every sensor on fog-a, one POST /migrate by hand.
#
#   CASE=kill   the destination dies in the middle of the migration. fog-b egress gets DELAY_MS of
#               netem delay (so every exchange of the TCP channel takes that long and the phases
#               last seconds, not ms), then `docker kill fog-b` KILL_AFTER seconds after /migrate.
#               KILL_AFTER small -> before ACTIVATE_ACK: expect rollback (mig_abort), sensors stay on
#               fog-a. KILL_AFTER large -> during FORWARD: no rollback (SPEC §5.4), mig_done (quiet if
#               nothing had to be forwarded, error if a FORWARD write failed); the
#               sensors find a broker again by failover.
#               DEATH=kill (docker kill) or DEATH=silence (all fog-b egress dropped with netem loss
#               100%: the same as dead for everyone else, without the Docker daemon; on 30 Nov a
#               docker kill during FORWARD hung the daemon ~6 min and froze fog-a's stdout logging).
#   CASE=dup    QoS 1 duplicates across a migration: fog-a's packets to the WSN are blackholed for
#               BLACKHOLE_S before the migration (PUBLISH processed and forwarded, PUBACK lost), so
#               sensors resend with DUP=1 after the switch. fog-b must recognise them (recent_msgids
#               moved with the state): broker `dup` on fog-b, 0 duplicates at the subscriber.
# Phase marks go to logs/runner.log (SPEC §8, node `mig`) with the Cooja time (sim_us).
set -euo pipefail
cd "$(dirname "$0")/.."

CASE=${CASE:?CASE=kill|dup}
P0=${P0:-60}; P1=${P1:-90}
DELAY_MS=${DELAY_MS:-500}; KILL_AFTER=${KILL_AFTER:-1}; BLACKHOLE_S=${BLACKHOLE_S:-4}
DEATH=${DEATH:-kill}
LOG=logs/runner.log

mark() {   # mark <event> [key=value ...]
  local sim_us
  sim_us=$(tail -n 50 logs/motes.log | awk '$1 ~ /^[0-9]+$/ {t=$1} END {print t+0}')
  echo "$(date +%s%3N) runner mig $1 - sim_us=$sim_us ${*:2}" | tee -a "$LOG"
}

migrate() {   # POST /migrate fog-a -> fog-b, all clients (no wait for the result)
  docker exec subscriber python -c "
import json, urllib.request
body = json.dumps({'dst': 'fd01::11', 'clients': 'all'}).encode()
req = urllib.request.Request('http://[fd01::10]:8000/migrate', data=body, method='POST')
print(json.load(urllib.request.urlopen(req, timeout=5)))"
}

mark p0_baseline duration_s="$P0" case="$CASE"
sleep "$P0"

case "$CASE" in
  kill)
    docker exec fog-b tc qdisc add dev eth0 root netem delay "${DELAY_MS}ms"
    mark migrate src=fd01::10 dst=fd01::11 delay_ms="$DELAY_MS"
    migrate
    sleep "$KILL_AFTER"
    mark kill_dst after_s="$KILL_AFTER" death="$DEATH"
    if [ "$DEATH" = silence ]; then
      docker exec fog-b tc qdisc change dev eth0 root netem loss 100%
    else
      docker kill fog-b >/dev/null
    fi
    ;;
  dup)
    mark blackhole duration_s="$BLACKHOLE_S"
    docker exec fog-a ip -6 route replace blackhole fd00::/64
    sleep "$BLACKHOLE_S"
    mark migrate src=fd01::10 dst=fd01::11
    migrate
    sleep 1
    docker exec fog-a ip -6 route replace fd00::/64 via fd01::2
    mark route_back
    ;;
  *) echo "unknown CASE=$CASE" >&2; exit 2 ;;
esac

sleep "$P1"
mark end
