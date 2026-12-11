#!/bin/sh
# Runs one Temporal service, named by $SERVICE, bound to this container's address.
#
# Supervises the server the way an orchestrator would: a server that exits on
# its own (for example, it can't reach Postgres while starting) is restarted.
# SIGTERM is forwarded and ends the container, so Antithesis stop faults work;
# kill faults kill the whole container, and Antithesis restarts it.
set -u
child=0
trap 'echo "entrypoint: SIGTERM, stopping temporal-server"; [ "$child" -ne 0 ] && kill -TERM "$child" 2>/dev/null; wait "$child"; exit 0' TERM INT
while :; do
  BIND_ON_IP=$(getent hosts "$(hostname)" | awk '{print $1; exit}')
  export BIND_ON_IP
  /usr/local/bin/temporal-server --config-file /etc/temporal/temporal.yaml --allow-no-auth start --service "$SERVICE" &
  child=$!
  wait "$child"
  rc=$?
  echo "entrypoint: temporal-server ($SERVICE) exited with code $rc; restarting in 1s"
  sleep 1
done
