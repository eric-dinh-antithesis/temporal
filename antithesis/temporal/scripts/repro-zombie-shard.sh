#!/bin/sh
# Local reproduction of issue C: a history host that lost a shard without
# noticing (it was paused, so it never wrote) keeps its old shard context and,
# when the ring hands the shard back, serves reads from a cache that predates
# the other host's writes.
#
# 1. Start a workflow that waits for one signal, and read it (loads the owner A's cache).
# 2. Pause A until the ring moves the shard to another host B.
# 3. Signal the workflow; B completes it.
# 4. Unpause A; the shard maps back to A, which still holds its old context.
# 5. Read the workflow through the frontend: A answers from its stale cache.
#
# Usage: scripts/repro-zombie-shard.sh   (leaves the stack up; `docker compose down -v` to clean up)
set -eu
HERE=$(cd "$(dirname "$0")/.." && pwd)
cd "$HERE/config"
log() { echo "[$(date +%T)] $*"; }
td() { docker compose exec -T history2 tdbg --address frontend2:7233 "$@"; }
# The client closes the connection when its input ends, so hold stdin open
# until the reply line arrives.
rpc() { { echo "$1"; sleep 25; } | docker compose exec -T client1 sh -c 'socat - TCP:localhost:7000 | head -1'; }
WF=zombie-$(date +%s)
W="--workflow-id $WF"
state() { # cache and database status/nextEventId as served via frontend2
  td --namespace probe execution describe $W 2>&1 | awk '/Database mutable state/{db=1} /"status":|^  "nextEventId"/{gsub(/[ ,]/,""); printf "%s%s ", (db?"db.":"cache."), $0} END{print ""}'
}

docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker compose build -q
docker compose up -d
# The driver only sets up the cluster and namespace; it stays idle without /workload-active.
until docker compose logs driver 2>/dev/null | grep -q "setup complete"; do sleep 2; done

log "starting $WF (waits for 1 signal)"
rpc "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"start\",\"params\":{\"plan\":{\"id\":\"$WF\",\"steps\":[],\"signals\":1}}}"
sleep 2
SHARD=$(td --namespace probe execution describe $W 2>&1 | grep -oE "Shard Id: [0-9]+" | grep -oE "[0-9]+$")
OWNER=$(td history-host describe --shard-id "$SHARD" 2>&1 | grep -oE '"address": *"[0-9.]+' | grep -oE '[0-9.]+$')
A=$(for h in history1 history2 history3; do [ "$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' $h)" = "$OWNER" ] && echo $h; done)
log "$WF is on shard $SHARD, owned by $A ($OWNER); cache now: $(state)"
[ "$A" = history2 ] && { log "owner is history2 (the tdbg host); rerun for another shard"; exit 1; }

log "pausing $A"
docker pause "$A" >/dev/null
until NEW=$(td history-host describe --shard-id "$SHARD" 2>&1 | grep -oE '"address": *"[0-9.]+' | grep -oE '[0-9.]+$') && [ -n "$NEW" ] && [ "$NEW" != "$OWNER" ]; do sleep 2; done
log "shard $SHARD moved to $NEW; signalling $WF"
until rpc "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"signal\",\"params\":{\"id\":\"$WF\",\"sig\":1}}" | grep -q '"outcome":"ok"'; do sleep 2; done
until td --namespace probe execution describe $W 2>&1 | sed -n '/Database mutable state/,$p' | grep -q COMPLETED; do sleep 1; done
log "completed on $NEW: $(state)"

log "unpausing $A"
docker unpause "$A" >/dev/null
until [ "$(td history-host describe --shard-id "$SHARD" 2>&1 | grep -oE '"address": *"[0-9.]+' | grep -oE '[0-9.]+$')" = "$OWNER" ]; do sleep 1; done
log "shard $SHARD routes to $A again"
for i in 1 2 3 4 5 6 7 8 9 10; do log "read $i: $(state)"; sleep 1; done
