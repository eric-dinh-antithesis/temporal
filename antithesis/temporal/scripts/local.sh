#!/bin/sh
# Local loop: coverage builds, SDK output, a few minutes of workload, then
# evidence copied to a fresh directory outside the config dir.
# Usage: scripts/local.sh [seconds-of-workload] [outdir]
set -eu
SECS=${1:-300}
HERE=$(cd "$(dirname "$0")/.." && pwd)
OUT=${2:-/tmp/temporal-antithesis-local/$(date +%Y%m%d-%H%M%S)}
mkdir -p "$OUT"
cd "$HERE/config"
dc() { docker compose -f docker-compose.yaml -f ../local/docker-compose.coverage.yaml "$@"; }

dc down -v --remove-orphans
dc build
dc up -d
dc exec -T driver /opt/antithesis/test/v1/main/first_start_workload
timeout 600 sh -c 'until docker compose -f docker-compose.yaml -f ../local/docker-compose.coverage.yaml exec -T driver grep -qs antithesis_setup /tmp/sdk.jsonl; do sleep 5; done'
echo "setup complete; running workload for ${SECS}s"
sleep "$SECS"
dc exec -T driver jq --version >/dev/null && dc exec -T client1 socat -V >/dev/null && dc exec -T history1 psql --version >/dev/null && echo "debug tools present"
dc cp driver:/tmp/sdk.jsonl "$OUT/sdk-driver.jsonl"
for c in client1 client2 client3; do dc cp "$c:/coverage/$c/sdk.jsonl" "$OUT/sdk-$c.jsonl" || true; done
dc logs --no-color > "$OUT/compose.log" 2>&1
dc stop
# Coverage counters are written on exit; copy them out from a stopped container.
dc cp client1:/coverage "$OUT/coverage" || true
dc ps -a > "$OUT/ps.txt"
echo "evidence in $OUT"
jq -rs '[.[].antithesis_assert // empty] | group_by(.message)[]
  | select(if .[0].assert_type == "sometimes" then any(.hit and .condition) | not
           else any(.hit and (.condition | not)) or (.[0].must_hit and (any(.hit) | not)) end)
  | "\(.[0].display_type)\t\(.[0].message)"' "$OUT"/sdk*.jsonl | tee "$OUT/would-fail.txt"
dc down -v --remove-orphans
