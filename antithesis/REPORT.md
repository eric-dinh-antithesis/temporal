# Antithesis report: Temporal, "no workflow is stuck or lost"

Status: **final** (2026-12-11). Temporal commit `16fab0b0b`. PostgreSQL
persistence through the `postgres12` (lib/pq) plugin, 2 frontend / 3 history /
2 matching / 1 worker service, 3 Go SDK worker clients, `high_availability`
faults.

## Summary

| Guarantee check (main run) | Result |
| --- | --- |
| an acknowledged workflow is never lost | **pass** (991 checks) |
| a workflow closes only with a status the driver's requests allow | **pass** (999) |
| a completed workflow returns the result of its whole plan | **pass** (971) |
| the cluster recovers once faults stop | **pass** (1.2k) |
| every client answers once faults stop | **pass** (1.2k) |
| **every workflow finishes once faults stop** | **FAIL**: 37 counterexamples, 2 distinct incidents → issues A + B |
| a completed workflow's history holds its completion event | **FAIL**: 51 counterexamples → issue C |
| a request never finds a workflow missing … | FAIL: workload false positive (fixed after the run) |
| No unexpected crashes: dash | FAIL: self-inflicted during triage |

**No workflow was lost.** Workflows **do get stuck**, for 40+ minutes with
the database healthy. Two compounding defects cause it, both already reported
upstream in some form (issues A and B). Issue C (stale reads from a history
host that lost its shard) is a consequence of the same membership divergence.
I found no existing report of it.

All exploration assertions passed in the main run: unknown start, signal,
cancel and terminate outcomes, client restarts, lost activity attempts,
history replays, continue-as-new and child completions. Instrumentation:
every component instrumented with symbols. That covers 2,184 modules in
`temporal-server`, 63 in the client (workload plus Temporal Go SDK) and 2 in
the driver. `Every instrumented module has symbols` passed.

---

# A. Persistence calls block ~15 min on half-open Postgres connections, so membership heartbeats, server startup and matching partitions stall

`every workflow finishes once faults stop`

When Postgres disappears without a TCP reset (killed, partitioned, or back on
a new IP), every lib/pq call on a pooled connection to the old server blocks
until the kernel's TCP retransmission timeout, about 15–16 min. **Context
deadlines don't help.** On cancel, lib/pq (`conn_go18.go` `watchCancel`) only
sends a `CancelRequest` over a *new* connection, and never closes or sets a
deadline on the stuck socket. The Postgres log fills with `PID … in cancel
request did not match any process`. In the Antithesis run this blocked:

- **Membership heartbeats.** `ringpop.(*monitor).startHeartbeatUpsertLoop`
  → `upsertMyMembership(rpo.lifecycleCtx, …)` has no per-call deadline
  (`common/membership/ringpop/monitor.go:420`). frontend2, matching1 and
  matching2 stopped heartbeating at the Postgres kill, though their processes
  ran on. Goroutine dump: `[IO wait, 12 minutes]` in
  `lib/pq.(*conn).recvMessage` ← `postgresql.(*db).UpsertClusterMembership`.
- **Server startup.** A restarted matching1's main goroutine sat in IO wait
  for 11 min in `GetClusterMetadata` ← `GetCurrentClusterMetadata`. It never
  finished starting, never wrote a membership row, and never joined.
- **A matching partition.** On matching2, `UpdateTaskQueue` →
  `LockTaskQueues` (`SELECT … FOR UPDATE` in a transaction) had been blocked
  11 min **while holding the partition's lock**. 103 goroutines were queued
  behind it in `priBacklogManagerImpl.getSubqueueForPriority`, plus
  `GetUserData`, `SyncState` and `BacklogStatsByPriority`, so the partition
  dispatched nothing.

The stalled heartbeats make healthy nodes invisible to any node that
bootstraps meanwhile, which leads to issue B.

## Reproduction

`antithesis/temporal/scripts/repro-halfopen-db.sh` (needs Docker; builds this
harness's images from the repo). It starts the cluster and workload, then
replaces Postgres's IP with a container that silently drops packets and brings
Postgres back on a new IP. Result on this commit:

```
[19:55:03] postgres back at 172.18.0.15 (old IP 172.18.0.2 now silently drops packets)
[19:59:03] heartbeat ages after 240s (stalled nodes stop advancing):
1|172.18.0.14|00:04:07   1|172.18.0.7|00:04:11   2|172.18.0.10|00:04:13   2|172.18.0.11|00:04:14
2|172.18.0.9|00:00:08    3|172.18.0.12|00:04:03  3|172.18.0.8|00:04:13   4|172.18.0.13|00:04:06
...8 min after: still 7m48s–7m59s stale
matching2 goroutines: [IO wait, 8 minutes] in postgresql.(*db).GetContext (8), ExecContext, BeginTx
workflow completions: ~258 in the first ~2 min, 44 in the ~10 min after the move
```

## Details

* Antithesis run: [`ae6544f20f9a45d759c5c6bd51171bd4-68-0`](https://honey-whale.antithesis.com/run?run_id=ae6544f20f9a45d759c5c6bd51171bd4-68-0)
* Incident 1: input hash `-5235138368739072516`, vtime `792.0` (36 workflows stuck; Postgres killed at vtime 37.8)
* Incident 2: input hash `788614552601693424`, vtime `745.0` (39 workflows stuck)
* Version: `16fab0b0b`

**Known upstream.** temporalio/temporal **#12449** ("Some persistence callers
have no deadline, so they stay blocked on a silent Postgres connection", open)
names the heartbeat loop and notes that lib/pq blocks even with deadlines
(lib/pq#620). PR **#13227** (open) adds a 5 s heartbeat deadline. Related:
**#12246**, wedged shard writes after a Postgres failover. **New here:**
(1) server *startup* blocks in `GetCurrentClusterMetadata`, so a restarted
node never joins. (2) matching's `UpdateTaskQueue`/`LockTaskQueues` blocks
while holding the partition lock, freezing dispatch for the partition. Under
lib/pq, #13227's deadline alone would not unblock any of these.
**#13237** ("WorkflowTaskScheduled remains pending after History service
recovery", open, Postgres, no root cause yet) matches this symptom exactly.

<details><summary>Evidence</summary>

- Transfer queues on all 8 shards were empty: history had dispatched. Matching's
  `tasks` table held 235 workflow tasks on `/_sys/probe/1` (+26, +9 on other
  partitions). All containers up, and all 3 SDK workers polling.
- `cluster_membership` at the incident: frontend2, matching1 and matching2 last
  heartbeated 18:01:29–18:01:42; Postgres was killed ~18:01:43.
- Goroutine dumps were taken with SIGQUIT in throwaway exec branches.

</details>

---

# B. Split ringpop rings never re-merge: the healer only knows the bootstrap host list

`every workflow finishes once faults stop`

`ringpop/monitor.go` builds ringpop's discovery provider **once**, at
bootstrap, as `statichosts.New(hostPorts...)` (line 250). The list comes from
`fetchCurrentBootstrapHostports`, which keeps only rows heartbeated within
`healthyHostLastHeartbeatCutoff` = 20 s (line 36). ringpop-go's partition
healer runs every 30 s, but only against that frozen list. After issue A:

- nodes restarted during the stall have lists without the stalled nodes;
- the stalled nodes only know the restarted nodes' *old* IPs.

Neither side's healer ever contacts the other. In the run, frontend1, history1,
history3 and worker1 formed a ring with **no matching hosts**. frontend2,
history2, matching1 and matching2 formed another. Workflows routed through the
first ring could not get tasks dispatched.

Multiverse debugging session `60f0e48e2826c3e57c4ac2d73bf46ad0-68-0`, from
incident 1:

| Time after the Postgres kill | Stalled nodes' heartbeats | frontend1's ring: matching hosts | Workflow completions/min |
| --- | --- | --- | --- |
| ~13 min | 756–769 s stale | none | ~1–2 |
| ~16 min | **resume** (issue A ends) | none | ~1–3 |
| ~30 min | all fresh | none | ~1–3 |
| ~35 min | all fresh | none | ~2 |
| ~42 min | all fresh | **none** (frontend1: 1 FE, 2 history, 0 matching, 1 worker; frontend2: 1 FE, 1 history, 2 matching) | ~1–4 |

The split was not reproduced locally. There, one history node's heartbeat kept
working and bridged both sides. #12792 has a deterministic local repro of the
same mechanism.

## Details

* Antithesis run: [`ae6544f20f9a45d759c5c6bd51171bd4-68-0`](https://honey-whale.antithesis.com/run?run_id=ae6544f20f9a45d759c5c6bd51171bd4-68-0)
* Input hash: `-5235138368739072516`
* vtime: `792.0`
* Version: `16fab0b0b`

**Known upstream.** temporalio/temporal **#12792** ("Service stays in a
single-node ring after restarting during a DB outage", open). Fix PRs
**#12938** (periodic membership rediscovery, open) and **#11431** (dynamic
healer targets, open); see also #11429. This run adds a second trigger:
silently stalled heartbeats (issue A) on *running* nodes, not only a restart
during an outage, and confirms the split outlasts the heartbeat recovery by
26+ minutes.

---

# C. History serves reads from a shard it no longer owns, so a completed workflow reads as running

`a completed workflow's history holds its completion event`

While frontends disagree about ring membership (issue B), they route the same
shard to different history hosts. A host that has lost the shard in the
database (`shards.range_id` moved on) keeps serving **reads** from its cached
mutable state. Writes are fenced by range_id; reads are not. At wf-178's
moment, the same workflow read two ways:

| Path | Its ring's history hosts | Mutable state served | Database |
| --- | --- | --- | --- |
| via frontend1 | only history3 | **RUNNING, nextEventId 22** | COMPLETED, 24 |
| via frontend2 | history1, history2 | COMPLETED, 24 | COMPLETED, 24 |

A client's Describe (via frontend2) said COMPLETED. Its next
`GetWorkflowExecutionHistory` with the close-event filter (via frontend1)
returned an **empty history**, because the history API returns no events for a
close-only, non-waiting read of a running workflow
(`service/history/api/getworkflowexecutionhistory/api.go`). Clients can see a
workflow go backwards, COMPLETED then RUNNING. A `run.Get` long-poll routed to
the stale host waits for a notification that never comes there. The window
lasts as long as the ring views differ: 20–40 s in one branch, and issue B
shows divergence can last 40+ minutes.

The run hit this 51 times (wf-176, wf-178, wf-201, wf-219, …) and shakedown 2
once (wf-36, where history1 had reacquired the shard yet its cache still held
the pre-completion state).

## Details

* Antithesis run: [`ae6544f20f9a45d759c5c6bd51171bd4-68-0`](https://honey-whale.antithesis.com/run?run_id=ae6544f20f9a45d759c5c6bd51171bd4-68-0)
* Input hash: `7331651344434245095`
* vtime: `206.18`
* Version: `16fab0b0b`
* Also: run `ae3a2cb2b31ffcacb8001ba0e0166708-68-0`, hash `2646138287802068347`, vtime `142.14`

**Known status.** Searched temporalio/temporal issues (stale read, shard
ownership, close event, membership divergence). I found no match.

---

## Not Temporal bugs

- **`a request never finds a workflow missing while it must still be running`**
  (wf-244 @ 496.4) is a workload false positive. Signal 1 had arrived with an
  unknown-outcome signal-with-start, and a concurrent signal 2 let the
  workflow finish, so the signal-1 resend got NotFound. The driver judged that
  by send-time state; it now uses reply-time state (`cmd/driver`).
- **`No unexpected crashes: dash`** (@ 792.04) was self-inflicted by a triage
  exec whose `pgrep -f` matched its own shell.
- **Harness bugs found and fixed in shakedown 1:**
  - The Go SDK's local-activity `ScheduleToCloseTimeout` defaults to
    `StartToCloseTimeout`, so the workload now sets it explicitly.
  - Servers exit by design if Postgres is down at startup; added a
    supervising entrypoint.
  - The cluster-metadata bootstrap race when services start together; the
    other services now start after frontend1.

## Runs and compute

Budget raised from 200 to 300 compute hours during the task.

| Run | Purpose | Compute hours |
| --- | --- | --- |
| `82d5055aad036035e30b262c4c8cdc68-68-0` | shakedown 1 | 12.0 |
| `ae3a2cb2b31ffcacb8001ba0e0166708-68-0` | shakedown 2 | 23.9 |
| `cab05d01f976cae4eb23dacdcc56239c-68-0` | debugging session (issue C, shakedown 2) | 6.7 |
| `ae6544f20f9a45d759c5c6bd51171bd4-68-0` | **main run**, 120 h budget, cancelled at 2h14m to finish triage | ≈107 (not yet in usage report) |
| `60f0e48e2826c3e57c4ac2d73bf46ad0-68-0` | multiverse debugging session (issues A/B) | ≈55 (not yet in usage report) |

Total ≈205 of 300.

## Suggested next steps

- Root-cause issue C further: why a host that lost a shard keeps serving it.
  Does the shard controller only learn of lost ownership on a write?
- Rerun the workload with the `postgres12_pgx` plugin, which closes stuck
  sockets on cancel, to separate issue A's driver part from its missing
  deadlines.
- Rerun after #12938/#13227 land to confirm the stuck-workflow property passes.
