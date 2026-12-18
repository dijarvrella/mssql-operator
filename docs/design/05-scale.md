# 5. Scale check: ~85 groups on three instances

Inputs (all from `_work/gov-127/sql-live/`, measured 2026-11-17): 83 group databases today, 616 GB data +
171 GB log (`sizes.txt`), log generated 532,028,874,752 bytes between SQL start 2026-11-11 23:34 and
2026-11-17 20:38 (`combined.txt` logflush total, `load.txt` start time) = ~141 h, so **~3.8 GB/h, ~1 MB/s
average** across all databases. Planning number below: 85 groups.

## 5.1 Replicas per instance

| | **Enterprise, 3 replicas (default)** | Standard mode (2 replicas) |
|---|---|---|
| Groups with a replica on each instance | 85 | ~57 |
| Primaries per instance (normal) | ~28 | ~28 |
| Secondary databases per instance | ~57 | ~29 |
| Replicas in the tier | 255 | 170 |
| After one member is lost: primaries per survivor | ~42 | ~42 |
| After one member is lost: secondaries per survivor | ~43 (every group keeps one) | ~15 (the rest Exposed) |

Microsoft has tested up to 10 availability groups and 100 databases per machine; it is "not a binding
limit"; overload shows as worker thread exhaustion, slow HADR DMVs, stalled dispatcher dumps
[verified: prerequisites doc]. 85 groups per instance (default mode) is **beyond the tested group count**, below the
tested database count. Test T27 runs the full count with load before any tenant moves.

## 5.2 Worker threads

Per Microsoft [verified: prerequisites doc]: availability groups use at most `max worker threads - 40`;
each primary database has 1 log capture thread and 1 log send thread per secondary database; SQL Server
2022 and later use an instance-level parallel redo pool; idle HADR threads are released after ~15 s. Default
`max worker threads` at 32 logical CPUs is 960 [verified: max worker threads doc].

| | Today (one primary, 83 dbs, 1 secondary) | **Enterprise 3 replicas, per instance (default)** | Standard mode, per instance |
|---|---|---|---|
| Log capture threads (busy databases only) | 83 | ~28 | ~28 |
| Log send threads | 83 | ~56 | ~28 |
| Redo | 83 secondary dbs on the other instance | ~57 dbs, shared redo pool | ~29 dbs, shared redo pool |
| After member loss, per survivor | n/a (all fail over) | ~42 capture + ~42 send (one secondary left per group) | ~42 capture + ~15 send (Exposed groups send nothing) |

So per instance the HADR thread demand is at or below today's single primary, which runs with 242 running
requests and a secondary with 404 current tasks and empty work queues (`pressure.txt`,
`pressure-secondary.txt`). The unknown is the fixed cost per availability group (state machine, HADR
DMVs, mirroring session bookkeeping) at 85 groups per instance [unverified]. T27 measures: `sys.dm_os_schedulers`
`work_queue_count`, total workers in `sys.dm_os_workers`, latency of a `sys.dm_hadr_*` sweep (target < 1 s),
idle CPU of the instance with 85 groups and no load, and HADR waits.

The mirroring endpoint is one per instance, shared by all groups [verified: prerequisites doc]. One TCP
transport per instance pair is expected to carry all groups [unverified]; at ~1 MB/s average log volume
bandwidth is not a concern.

## 5.3 Seeding

Automatic seeding "is a single-threaded process that can handle up to five databases"; the primary's log
cannot be truncated for that database until seeding completes [verified: automatic seeding doc]. Whether
"five" is per group or per instance is [unverified]; the operator caps concurrency itself at
`seeding.maxConcurrentPerInstance` = 2 per source instance. Observed rate today ~220 MB/s
(20 GB in ~1.5 min, 53 GB in ~3 min, `project_oms_ag_crash_repair_oct12_2026.md`). The data volume caps at
512 MB/s and 20k IOPS (`k8s/platform/sql-ag/availability-group.yaml:79-80`).

| Seeding job | Size | Time at 220 MB/s, one stream [estimate] |
|---|---|---|
| Average database | ~9 GB | ~45 s |
| Largest (Shell-Headquarters) | 66.5 GB | ~5 min |
| Default mode: rebuild a member lost with its disk (85 secondaries) | ~616 GB data | ~47 min one stream; ~30-60 min with 2 streams [estimate]; not urgent, every group keeps two copies |
| Default mode: both secondaries for all groups without pre-seeding | ~1.23 TB | ~93 min one stream (migration avoids this by restoring from backups, section 8) |
| Standard mode: re-protection after losing a member (~57 groups, ~2/3 of data) | ~410 GB data | ~31 min one stream; ~20-45 min with 2 streams; urgent (groups Exposed) |

Trace flag 9567 (seeding compression) is off by default and trades CPU for bandwidth [verified]; T27
decides whether to set it.

## 5.4 Log backups and seeding

Backups stay CronJobs (owned by the platform repo, adapted in SQLOP-9), not operator code:
- The job lists `SQLDatabaseGroup` objects, connects to each group's Service (`sql-<group>`, which is the
  primary) with the `sqlop_backup` login, and runs the same `BACKUP ... TO URL` statements as today
  (`k8s/platform/sql-ag/maintenance-cronjobs.yaml:142-151, 209-224, 291-293`). Backups on a basic group's
  secondary are not allowed [verified: basic AG doc], so primary-only is the rule for both editions.
- Mutual exclusion with seeding through a Kubernetes Lease per database: the operator holds
  `sqlop-seed-<group>` for the whole seeding; the log job skips a database whose seed lease is held (prints
  `skip LOG <db> (seeding)`), and holds `sqlop-backup-<group>` while it backs up; the operator does not
  start a seed while that lease is held. The current DMV-based skip (lines 281-289) stays as a second guard.
  This removes the error 1412 failure (31 of 785 seedings failed that way, incident 2026-10-12).
- `status.lastLogBackup` is filled by the operator from `msdb.dbo.backupset` (max over all members, since
  history is per instance). Alert when older than 30 minutes.
- Twelve log backup slots an hour run against three instances instead of one; per-instance backup load drops
  to about a third.

## 5.5 Failover scale and recovery time

Today: losing or moving the primary moves all 83 databases. The 2026-11-10 planned failover left every
database unusable ~2-2.5 min; databases logged "Recovery completed in 123 second(s)" two seconds after the
old primary reconnected (`project_oms_ag_fts_and_failover_lessons_oct2026.md`). That wait matches
Microsoft's statement that with two replicas and REQUIRED 1 the new primary rejects connections until the
former primary rejoins [verified: HA doc]. It was not redo time.

New tier, one member dies [all estimates; measured in T03, T06, T27]:

| Phase | **Enterprise, 3 replicas (default)** | Standard mode |
|---|---|---|
| Detection (3 probes x 2 s + peer session timeout 10 s, overlapping) | ~10-12 s | ~10-12 s |
| Fence wait (lease 15 s + margin 5 s after the last renewal; overlaps detection) | ~10-15 s beyond detection | not required (P4c) |
| LSN comparison on both secondaries | <1 s | n/a |
| Promotions: ~28 groups, 8 in parallel per target, ~2-5 s each | ~8-20 s | ~8-20 s |
| Database recovery on a synchronized target (small redo queue) | ~1-10 s | ~1-10 s |
| EndpointSlice + kube-proxy | ~1-2 s | ~1-2 s |
| **Write outage, databases whose primary was on the dead member (~28)** | **~40-75 s** | **~25-60 s** |
| Write pause, databases with a secondary on the dead member | none (~57 groups, one secondary left) | ~28 groups, ~15-30 s, then Exposed |
| Other databases | none (all groups have a replica on every member) | none |

The fence wait is the price of the third replica: with two remaining secondaries the old primary could keep
committing with one of them, so it must be proven stopped first. Shortening the lease (e.g. 10 s) cuts the
wait at the cost of more false self-fences on API-server hiccups; T12 and T23 tune it.

This assumes the forced-failover variant chosen in T03 makes the new primary writable without waiting for the
old one (section 3.6). If T03 shows the 2-minute wait also happens after FORCE_FAILOVER with REQUIRED 1, the
U2 variant (remove the dead replica first) applies and adds ~2-5 s per group [estimate].

## 5.6 Memory, CPU, disk per member

- Memory: today's primary holds ~179 GB of buffer pages for all 83 databases (`q11.out`); the secondary,
  which only redoes log, also grew to ~202 GB total server memory (`pressure-secondary.txt`). In the default
  mode each member is primary for ~28 databases (~60 GB of hot pages) and redoes log for ~57; redo pages of
  write-heavy databases accumulate the same way, so a member may fill most of its 221,184 MB max server memory
  over days [estimate]. That is fine as long as primary pages win; the risk is primary page life expectancy
  dropping after a member loss (~42 primaries + ~43 secondaries per survivor). T27 measures page life
  expectancy and lazy writes per member at full count; if it is short, raise memory (next flavour) rather
  than reduce replicas. Standard mode needs less (fewer secondaries) and is capped at 256 GB buffer pool per
  instance (pricing doc section 5.1).
- Memory, measured evidence (placement plan, SQLOP-10, 2026-11-17, `buf-secondary.txt`): today's
  secondary, which only redoes log, holds **181 GB of buffer pool** (177 GB for the 83 databases) against
  180 GB on the primary, with the same top databases (Shell-HQ 20.9, ZubiiKids 17.2, SkoolKraft 14.7 GB).
  A secondary fills its pool with log-touched pages to about the size of the primary's. With three copies
  of every database and primaries split 28 / 27 / 28, **expect every member to sit near 170-180 GB of its
  ~216 GB max server memory at all times** (placement plan: normal ~54 GB primary pool + ~118 GB secondary
  pool = ~172 GB; survivor after a member loss ~167-169 GB) [estimate resting on one secondary; whether
  the pool shrinks proportionally when a member hosts two thirds of the databases is unknown].
  Consequences: (1) max server memory stays at 221,184 MB (~216 GB) on r3-256 nodes and is never lowered
  to "make room": a full pool is the normal state, not a leak, and alerts must not fire on total server
  memory near the cap; free memory outside SQL Server (~22 GB under the 238 GiB limit, plus the node's
  rest) must cover tempdb growth, thread stacks for ~255 replicas' workers, and the standalone test
  databases; (2) T27 must check memory as a pass criterion, not only record it: per member, total server
  memory, buffer pool split by database role (primary vs secondary pages via
  `sys.dm_os_buffer_descriptors` joined to the local role), page life expectancy, lazy writes/s and
  free-list stalls, steady state and for 1 h after a member loss; pass when page life expectancy stays
  above 1,000 s, free-list stalls stay at 0 and no memory grant waits appear (`RESOURCE_SEMAPHORE`). If
  it fails, the answer is the next flavour (more memory), not fewer replicas.
- CPU: today p95 15, max 22.6 cores for everything. Per member ~5-8 cores p95 normally, ~8-12 after a
  member loss, plus redo [estimate; the per-tenant skew is low: no tenant above 7 %].
- Disk: the default mode keeps 3 copies, ~790 GB per member (~2.4 TB in the tier); Standard mode keeps 2
  (~525 GB per member, up to ~790 GB per survivor after re-protection). Today's 3 TiB volumes are 42-47 % used, including
  test databases and leftovers (`df.txt`). Recommendation: 3 TiB per member (cost is space only; the storage
  class caps IOPS at 1 TiB already, `availability-group.yaml:79-80`).

## 5.7 Operator query cost (as built in SQLOP-5)

The group controller reads SQL Server state through a shared per-member snapshot: one batch of four
result sets (`sys.databases` with recovery model, updateability and last log backup LSN;
`sys.availability_groups` with sequence number, REQUIRED and the local role; one row per replica and
database from `sys.dm_hadr_availability_replica_states` and `sys.dm_hadr_database_replica_states`,
including each member's own last hardened LSN; running automatic seeding operations from
`sys.dm_hadr_automatic_seeding` without a completion time, started within 2 h: the DMV has no last-activity column, and the largest group database today, 66.5 GB, seeds in about 56 min at 20 MB/s, so a row older than 2 h no longer holds a seeding slot or the seed Lease and log backups of that database are skipped for at most 2 h). The
snapshot is cached per member for 5 s and shared by every group, at most 3 snapshot batches run at once,
and each member has one connection pool of at most 2 connections shared by snapshots and statements
(`internal/group/observe.go`, `tds.go`).

Cost of one reconcile of the whole tier (85 groups, 3 members), steady state:

| | per reconcile of one group | whole tier per 5 s window |
|---|---|---|
| Snapshot batches | 0-3 (cache hits after the first group) | **3** (one per member), regardless of group count |
| Changing statements | 0 | 0 |
| Connections | shared | at most 2 per member, 6 in the tier |
| Kubernetes reads | group, instance set, sa Secret, seed Lease by GET and the group list (uniqueness) and the group's seeding-slot Leases by LIST, from the API server; Service and EndpointSlice from a label-scoped cache | ~4 GETs + 2 LISTs per group per reconcile (30 s requeue in steady state: ~8 GETs/s and ~6 LISTs/s for 85 groups; the group LIST returns 85 small objects) |

Requeue triggers of a group: its own object, its EndpointSlice (label-scoped), its own requeue timer
(30 s healthy, 10-15 s otherwise, 1-2 s during a transition), and SQLInstanceSet events only when the
set's spec (generation) or a member's pod IP changes or the set is deleted. Probe results, rollout
progress and condition updates of the set no longer requeue all ~85 groups.

The instance set controller's probe is separate and per member (unchanged from SQLOP-4). Measured by unit
test: 85 groups x 3 members in parallel cost exactly 3 snapshot reads with at most the configured number
in flight (`TestSnapshotCacheOneBatchPerMemberPerTTL`). On a real SQL Server 2025 container with one
group the batch ran in single-digit milliseconds; its cost at 85 groups x 3 replicas on a member is part
of T27 (pass: DMV sweep < 1 s).

Production measured otherwise (2026-12-18, SQLOP-33): with about 85 availability groups per member
the check took 1-2.5 s (e8ad3a4) and, on the rollout of d20e4cf, 3-10 s and more (a timed out at its
10 s bound every pass). The reads were made inside the pass that needed them: once a member's check
took longer than the cache TTL (5 s), every pass of the one group worker waited for all three
members' checks in turn, about 20 s a pass, and the group controller fell from 70-110 passes a minute
to 2. The load test `TestGroupThroughputUnderSlowMembers` (build tag `load`) shows the same on both
builds with check times like those: 3 passes a minute at ~19 s each. Since then
(`--member-check-background`, default on) a pass takes a member's last check when it is older than
the TTL but younger than 30 s and does not wait: the next check of that member runs in the
background, one at a time per member. A pass that sent a statement to the member (Invalidate) still
waits for a check that began after it, and a check older than 30 s is waited for.
A check older than the TTL is only for reporting and requeueing: before any decision (any statement
through exec or a job, any Lease, Secret, EndpointSlice or annotation write, and a status patch that
changes primary, address, phase, transition, REQUIRED or generation) the pass calls `decide`, and a
pass that used such a check is abandoned there and run again at once on checks younger than the TTL
(the old rule), counted by `sqlop_group_stale_view_reruns_total`. Callers outside a group pass wait
as before, a cutover still invalidates and reads fresh, and the move controller's group-ready check
wants the group observed after the cutover step began.

Seeding concurrency: `SQLInstanceSet.spec.seeding.maxConcurrentPerInstance` (default 2, 1-5) bounds
automatic seeds onto one member. The bound is authoritative: before a JOIN a group must take one of the
member's slot Leases `sqlop-seedslot-<set>-<member>-<0..n-1>` (create, or take over an expired one with
the resourceVersion lock; the API server serialises concurrent takers), renewed while the seed runs and
deleted after; a group waiting for a slot shows `SeedingQueued` (envtest: 85 groups queueing for one
member with bound 2 produce exactly 2 JOINs). Seeding and log backups cooperate through two Leases per
group (section 5.4): the operator holds `sqlop-seed-<group>` (2 min, renewed) only while a seed of that
database is actually running (`sys.dm_hadr_automatic_seeding` on the primary, or within 2 min of the
JOIN) - a member that is down or behind does not hold it - and waits while the backup job holds
`sqlop-backup-<group>`. The
backup job side (take the Lease, skip a group whose seed Lease is held) is SQLOP-9.

