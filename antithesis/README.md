# Antithesis workloads for Temporal

## `temporal/`: no workflow is stuck or lost

**What it tests.** A Temporal cluster on PostgreSQL, with each service in its own
container (2 frontend, 3 history, 2 matching, 1 worker), runs under Antithesis
faults (`high_availability`: kills, stops, partitions, clogs, pauses, clock
skips). Three faulted client containers each run the real Temporal Go SDK. Each
holds a worker for the `probe` workflow and activity, plus a client that the
driver directs over JSON-RPC (the stateful-clients pattern). The SDK holds much
of the worker protocol (polling, sticky queues, task completion, retries), so
it has to fail the way it does in production.

**The driver** (`workload/cmd/driver`, a hegel state machine, fault-excluded)
starts probe workflows with random plans: timers, activities with planned
failures, heartbeating activities, local activities, child workflows,
continue-as-new chains, and 0–3 signals the workflow waits for. Starts go
through plain start, signal-with-start or eager start. The driver also sends
signals, cancels and terminates, resends starts whose outcome was unknown, and
reads workflows back through its own client.

**Properties checked:**

| Property | Kind |
| --- | --- |
| an acknowledged workflow is never lost (Describe never says NotFound) | always |
| a request never finds a workflow missing while it must still be running | always |
| a workflow closes only with a status the driver's requests allow | always |
| a completed workflow returns the result of its whole plan | always |
| the cluster recovers once faults stop (quiescent check) | always |
| every workflow finishes once faults stop (quiescent check, 10 min bound) | always |
| every client answers once faults stop | always |

The quiescent check is a hegel invariant run with faults paused. It waits for
the cluster to recover, resends unresolved starts and every outstanding signal,
then waits for every workflow the driver knows to close.

Exploration assertions mark unknown outcomes, retried starts, client restarts,
lost activity attempts, history replays, continue-as-new and child completions,
and cancel/terminate.

**Layout.**

- `config/docker-compose.yaml`: the `--config` dir (only this file).
- `server/`: the instrumented server image (`Dockerfile`, built from the repo
  root), its config template, and the schema setup script. `Dockerfile.coverage`
  is the local-coverage build.
- `workload/`: Go module with the `probe` workflow, the `client` and `driver`
  programs, and their Dockerfile (targets `client`, `driver`).
- `local/docker-compose.coverage.yaml`: local loop overrides.
- `scripts/local.sh [secs]`: run the local loop and list assertions that would fail.
- `scripts/launch.sh <compute-hours>`: build, validate and launch. On this machine, push
  straight to Artifact Registry: `ANTITHESIS_REPOSITORY=us-central1-docker.pkg.dev/molten-verve-216720/honey-pwhale-repository`
  (log Docker in with the `_json_key` from `~/hw.json` first).
- `scripts/repro-halfopen-db.sh [secs]`: local reproduction of the Postgres
  half-open-connection stall (REPORT.md, issue A).

Findings: see `REPORT.md`.

The repository's own code is unchanged. The server build adds the Antithesis Go
SDK to the image's copy of `go.mod` so its toolexec can instrument the server.
