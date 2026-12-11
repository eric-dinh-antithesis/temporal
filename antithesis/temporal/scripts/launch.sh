#!/bin/sh
# Build, validate and launch the Temporal workload in Antithesis.
# Usage: scripts/launch.sh <max-compute-hours> [description]
# Check the compute budget before running it.
set -eu
HOURS=${1:?usage: launch.sh <max-compute-hours> [description]}
DESC=${2:-"temporal: no workflow is stuck or lost"}
HERE=$(cd "$(dirname "$0")/.." && pwd)
REPO=$(cd "$HERE/../.." && pwd)
PLUGIN_VERSION=0.3.0

cd "$HERE/config"
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker compose -f docker-compose.yaml -f ../local/docker-compose.coverage.yaml down -v --remove-orphans >/dev/null 2>&1 || true
docker compose build
# The excluded containers must be exactly the driver.
excluded=$(docker compose config --format json |
  jq -r '.name as $p | .services | to_entries[] | .value.container_name // "\($p)-\(.key)-1"' |
  grep -E '^driver$')
[ "$excluded" = "driver" ] || { echo "fault exclusion regex matches: $excluded" >&2; exit 1; }

snouty validate "$HERE/config" --timeout 10m
snouty launch --launcher basic_test \
  --config "$HERE/config" \
  --description "$DESC" \
  --max-compute-hours "$HOURS" \
  --fault-tolerance high_availability \
  --fault-exclusions '^driver$' \
  --filter-logs-matching '"stacktrace":' \
  --param attrs.plugin_version=$PLUGIN_VERSION \
  --param attrs.workload=temporal-stuck-or-lost \
  --param attrs.sut_commit="$(git -C "$REPO" rev-parse --short HEAD)"
