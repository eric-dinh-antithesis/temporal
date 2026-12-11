#!/bin/sh
# One-shot schema setup: waits for Postgres, then creates and migrates the
# Temporal and visibility databases. Safe to rerun.
set -eu
until pg_isready -h postgres -p 5432 -U temporal >/dev/null 2>&1; do
  echo "waiting for postgres"; sleep 1
done
tool() { temporal-sql-tool --ep postgres -p 5432 -u temporal --pw temporal --pl postgres12 "$@"; }
tool --db temporal create || true
tool --db temporal setup-schema -v 0.0 || true
tool --db temporal update-schema -d /etc/temporal/schema/postgresql/v12/temporal/versioned
tool --db temporal_visibility create || true
tool --db temporal_visibility setup-schema -v 0.0 || true
tool --db temporal_visibility update-schema -d /etc/temporal/schema/postgresql/v12/visibility/versioned
echo "schema setup complete"
