#!/bin/sh
# Local reproduction of finding 2: Postgres dies and returns on a new IP while
# the old IP silently drops packets (as in Antithesis). lib/pq connections to
# the old address become half-open; persistence calls on them block until the
# kernel gives up, regardless of context deadlines. Membership heartbeats stop,
# restarted nodes can't see the stalled nodes, and workflows stop progressing.
#
# Usage: scripts/repro-halfopen-db.sh [stall-seconds]   (default 240)
# Leaves the stack running for inspection; `docker compose down -v` to clean up.
set -eu
STALL=${1:-240}
HERE=$(cd "$(dirname "$0")/.." && pwd)
cd "$HERE/config"
NET=config_default
OUT=/tmp/temporal-antithesis-repro/$(date +%Y%m%d-%H%M%S)
mkdir -p "$OUT"
log() { echo "[$(date +%T)] $*" | tee -a "$OUT/repro.log"; }
hb() {
  docker compose exec -T postgres psql -U temporal -d temporal -Atc \
    "select role, rpc_address, date_trunc('second', now() - last_heartbeat) as age
     from cluster_membership where last_heartbeat > now() - interval '30 minutes'
     order by role, rpc_address" | tee -a "$OUT/repro.log"
}
completions() { docker compose logs driver 2>/dev/null | grep -c "closed as" || true; }

docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker rm -f pg-blackhole >/dev/null 2>&1 || true
docker compose build -q
docker compose up -d
docker compose exec -T driver /opt/antithesis/test/v1/main/first_start_workload
until docker compose logs driver 2>/dev/null | grep -q "workload active"; do sleep 2; done
sleep 60
log "workload running; completions so far: $(completions)"

# The blackhole drops every packet before it takes the old IP, so clients
# never get a RST for their old connections (as when a node vanishes).
docker run -d --name pg-blackhole --cap-add NET_ADMIN alpine:3.20 \
  sh -c 'apk add -q iptables >/dev/null && iptables -A INPUT -j DROP && touch /ready && sleep infinity' >/dev/null
until docker exec pg-blackhole test -f /ready 2>/dev/null; do sleep 1; done
OLD=$(docker inspect -f "{{(index .NetworkSettings.Networks \"$NET\").IPAddress}}" postgres)
log "postgres at $OLD; disconnecting it and parking a blackhole on that IP"
docker network disconnect "$NET" postgres
docker network connect --ip "$OLD" "$NET" pg-blackhole
docker restart postgres >/dev/null
docker network connect --alias postgres "$NET" postgres
NEW=$(docker inspect -f "{{(index .NetworkSettings.Networks \"$NET\").IPAddress}}" postgres)
log "postgres back at $NEW (old IP $OLD now silently drops packets)"

sleep "$STALL"
log "heartbeat ages after ${STALL}s (stalled nodes stop advancing):"; hb
C1=$(completions)

log "restarting frontend1 and history1, which rebuild their ring from recent heartbeats"
docker restart frontend1 history1 >/dev/null
sleep 60
for fe in frontend1 frontend2; do
  log "ring via $fe:"
  docker compose exec -T history2 tdbg --address "$fe:7233" membership list-gossip 2>&1 |
    tr -d ' \n' | sed 's/},{"role"/}\n{"role"/g' | tee -a "$OUT/repro.log"; echo
done
sleep 120
C2=$(completions)
log "workflow completions in the 3 minutes after the restart: $((C2 - C1))"

log "goroutine dump of matching1 (SIGQUIT ends it; the entrypoint restarts it)"
docker kill -s QUIT matching1 >/dev/null
sleep 3
docker compose logs --no-color matching1 > "$OUT/matching1-dump.txt" 2>&1
grep -E "IO wait, [0-9]+ minutes" "$OUT/matching1-dump.txt" | head -5 | tee -a "$OUT/repro.log"
grep -E "postgresql\.\(\*db\)\.[A-Za-z]+" -o "$OUT/matching1-dump.txt" | sort | uniq -c | tee -a "$OUT/repro.log"
log "evidence in $OUT"
