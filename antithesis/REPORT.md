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
upstream in some form (issues A and B). Issue C is separate and, as far as I
could find, unreported. A history host that lost a shard without noticing
reuses its old shard context when the ring hands the shard back, and serves
reads from a cache that predates the other host's writes, so a COMPLETED
workflow reads as RUNNING. Ring churn triggers it, and B's divergence
prolongs it. It is reproduced locally by
`temporal/scripts/repro-zombie-shard.sh`.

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

# C. A history host keeps a shard context it lost to a newer range and serves stale reads from it when the ring routes the shard back

`a completed workflow's history holds its completion event`

A history host decides shard ownership from its **ring view only**
(`shard/controller_impl.go` `acquireShards` → `ownership.verifyOwnership`).
It checks the database lease (`AssertOwnership`, range_id) only in the startup
readiness check, during lingering, and in `clockConsistencyCheck` for task
tokens with newer vector clocks. **Reads never check it.**
`GetMutableStateWithConsistencyCheck` reloads from the database only when the
*caller* presents a newer version-history item or transition, which a first
read (Describe, a close-event history read) does not.

So:

1. Host A loads shard S (range r) and caches workflow W.
2. Ring churn moves S to host B, which bumps the range to r+1 (or more) and
   writes W, here completing it. A did not write to S meanwhile, so A never
   sees `ShardOwnershipLost`, and its shard context stays `IsValid()`.
3. The ring moves S back to A. `getOrCreateShardContext` finds the old, still
   "valid" context and reuses it. A's cache key includes that context's owner
   UUID, so the **pre-loss cache** is served.
4. Reads through A return W as it was before B's writes: RUNNING, an older
   nextEventId, and an empty close-event history. This lasts until A's next
   write to S (for example, a queue-state update) hits the range fence and
   closes the zombie context.

**Evidence (multiverse debugging session
`5a117a7162c2952a2890ea828279f0d0-68-0` on shakedown 2, at wf-36's failure
moment `2646138287802068347` @ 142.14):**

- Database: shard 8 `range_id` 9, owner string
  `10.89.0.22:7234-13-…` (history1).
- `tdbg history-host describe` through **both** frontends routed shard 8 to
  **history3 (10.89.0.31)**. history3's loaded shards were `[8,1,5,6]`;
  history1's were `[7,2]`.
- Three consecutive Describes of wf-36 via frontend1: cache **RUNNING,
  nextEventId 13**, then COMPLETED/17, then COMPLETED/17. The database had
  COMPLETED/17 throughout, with history events 13–16 present. history3
  answered from its old cache once, then noticed and reloaded.
- The log shows history1 at range 7 failing a write at 139.26 with "Failed to
  lock shard. Previous range ID: 7; new range ID: 8". history3 had taken
  shard 8 at range 8 and cached wf-36 then. history1 later retook it at
  range 9 and legitimately completed wf-36. When the ring handed shard 8 back
  to history3, its range-8 context was still considered valid.
- In the main run, the same shape occurred via the persistent ring
  divergence of issue B. frontend1's ring routed shard 4 to history3, which
  served RUNNING/22 while the database had COMPLETED/24.

Clients can observe a workflow go backwards (COMPLETED → RUNNING), and a
`run.Get` long-poll routed to the zombie context waits for a completion it
will never see there.

## Reproduction

`antithesis/temporal/scripts/repro-zombie-shard.sh` (needs Docker; builds
this harness's images). It starts a workflow that waits for one signal, reads
it so its shard owner A caches it, then `docker pause`s A until the ring moves
the shard to B. It signals the workflow so B completes it, unpauses A, and
reads the workflow as soon as the shard routes back to A. It reproduced in 2
of 2 runs that got past setup (a third aborted before the pause):

```
[21:03:15] zombie-1797022814 is on shard 6, owned by history3 (172.18.0.12); cache now: RUNNING nextEventId 5
[21:03:15] pausing history3
[21:03:30] shard 6 moved to 172.18.0.8; signalling zombie-1797022814
[21:03:56] completed on 172.18.0.8: cache COMPLETED 10, db COMPLETED 10
[21:03:56] unpausing history3
[21:03:56] shard 6 routes to history3 again
[21:03:56] read 1: cache RUNNING nextEventId 5   db COMPLETED nextEventId 10   <- stale
[21:03:58] read 2: cache COMPLETED nextEventId 10 db COMPLETED nextEventId 10
```

("cache" is the mutable state served by the host the frontend routes to;
"db" is the persisted row, both from `tdbg workflow describe`.) The zombie
context heals within about 2 s locally, as soon as history3's next write to
the shard hits the range fence. Under sustained ring divergence (issue B) it
lasted much longer in Antithesis.

## Details

* Antithesis run: [`ae3a2cb2b31ffcacb8001ba0e0166708-68-0`](https://honey-whale.antithesis.com/run?run_id=ae3a2cb2b31ffcacb8001ba0e0166708-68-0)
* Input hash: `2646138287802068347`
* vtime: `142.14`
* Version: `16fab0b0b`
* Also main run [`ae6544f20f9a45d759c5c6bd51171bd4-68-0`](https://honey-whale.antithesis.com/run?run_id=ae6544f20f9a45d759c5c6bd51171bd4-68-0), hash `7331651344434245095`, vtime `206.18` (51 occurrences)

**Known status.** Searched temporalio/temporal issues (stale read, shard
ownership, zombie shard, close event, membership divergence). I found no
match.

**Where to look.** Re-validate the range lease when a shard returns to a host,
or whenever ring ownership changes for a shard already loaded. Or treat an
ownership flip as invalidating the old context, so `getOrCreateShardContext`
never reuses a context that may have been superseded.

---

## Not Temporal bugs

- **Harness caveat found while debugging:** 8 server processes × (20 + 5)
  connections can exceed Postgres's default `max_connections` (100). Late in
  shakedown 2, `psql` got `FATAL: sorry, too many clients already`. Temporal
  retries, but some requests may have failed or slowed for this reason rather
  than because of faults. Lower `maxConns` or raise `max_connections` before
  the next run.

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
| `5a117a7162c2952a2890ea828279f0d0-68-0` | multiverse debugging session (issue C), cancelled early | ≈30 (not yet in usage report) |

Total ≈235 of 300.

## Suggested next steps

- Rerun the workload with the `postgres12_pgx` plugin, which closes stuck
  sockets on cancel, to separate issue A's driver part from its missing
  deadlines.
- Rerun after #12938/#13227 land to confirm the stuck-workflow property passes.
