# 4. Operations

All statements below run with the session-context prefix from section 3.5 where they change roles or
membership. Every operation starts with a generation write (section 3.1) and is resumable from its
recorded `transition.step`.

## 4.1 Automatic failover of only the affected databases

Node death, instance crash, pod deletion, or a frozen instance (probe failures while the pod is Ready)
on member X:
1. Member X becomes Suspect (section 3.6, detection 6-9 s), confirmed by peers (session timeout 10 s).
2. Only groups with a replica on X are touched:
   - primary on X (~28 groups): unplanned failover to the better of the two secondaries;
   - secondary on X (~57 groups, default 3 replicas): status only (`connected: false`, `promotable: false`);
     REQUIRED 1 stays satisfied by the other secondary, writes are not affected;
   - Standard mode, standby on X: mark not promotable, REQUIRED 0 (Exposed).

   > **Note (SQLOP-15, 2026-11-18):** measured on kind, "writes are not affected" does not hold as
   > written: commits of every group whose primary loses a synchronous secondary stall for about the
   > session timeout (10.3-10.9 s, n = 20) before they continue. See
   > [16-dev-cluster-findings.md](16-dev-cluster-findings.md), D7. The design decision is the owner's.
   > The stall is bounded by the replicas' SESSION_TIMEOUT, which is
   > `spec.failover.sessionTimeoutSeconds` on the instance set (section 4.5, "Session timeout").
3. In the default mode every group has a replica on X, but only those with the primary there
   change role.
4. Gray failure (`sp_server_diagnostics` reports error, or the database is SUSPECT/RECOVERY_PENDING on the
   primary): per-group failover of that database only, through the planned path if the old primary still
   answers (OFFLINE works) or the unplanned path otherwise. v0.46's readiness probe that marks the whole pod
   NotReady when any primary database is broken (`internal/controller/ag_helpers.go:135`) is replaced by a
   per-group check in the poller; pod readiness only means "the instance answers".

Throttle: at most `maxParallelRoleChanges` (8) promotions in flight per target member, so 28 promotions run
in about 4 batches. Order: heavy writers (`weight` 3) first, then by size.

## 4.2 Planned failover of one database (with demotion)

Trigger: `kubectl annotate sqldg oms-skoolkraft sqlop.digitaldisruptors.tech/move-primary-to=c` (one-shot; the
operator removes the annotation and records the result in status and an Event). Sequence in section 3.5.
Refused (condition and Event, no action) when: target not promotable, a seeding or backup lease is held
for the database, the group is Exposed, or another transition is in progress. Outside a maintenance window a
human-initiated move is allowed (the human chose the time); automatic moves are not.

As built (SQLOP-6): the move is OFFLINE + FORCE_FAILOVER (the non-forced FAILOVER was tested and
rejected, 3.5), then step `Resynchronize` brings every other replica back with the ladder of 3.5.2
(SET ROLE on every replica in the reconcile of the promotion, old primary first and the same way;
RESUME only once the member's recovery ended and the new primary shows it suspended, checked from the
new primary after 2/5/15/30 s; then the copy-preserving rejoin) and the move is Done only when the new
primary shows every replica CONNECTED, SYNCHRONIZED and not suspended, or Done-degraded after 2 min.
The address is published once the new primary accepts writes; expected write outage about 2-7 s, growing with the old primary's recovery work
(3.5.2). The seed Lease is held for the whole move and while the ladder works: the log backup job
must honour it. Refused on Standard edition (section 7). What a person sees and does:

| Condition | Meaning | What to do |
|---|---|---|
| PlannedMove `Resynchronizing` | promoted; the ladder is working | wait; the message lists each replica's rung |
| PlannedMove `DoneDegraded` + `ResyncIncomplete=True` + `Protected=False/ResyncIncomplete` | the move ended after 2 min with a replica not SYNCHRONIZED; the new primary is recorded | planned moves of the group (and the restart of the member holding its primary) are refused until it clears; follow `ReplicaDisconnected` / `ResyncNeedsRejoin` |
| PlannedMove `Settling` | every replica SYNCHRONIZED; Done after it held for 30 s | wait |
| PlannedMove `WritesRefused` + Blocked `WritesRefused` | no secondary SYNCHRONIZED: the primary refuses writes (msg 988); the address stays published | bring one secondary back (rejoin), or, as an explicit decision, `SET (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 0)`; the operator never lowers REQUIRED |
| `EpochChanged=True` | the primary's epoch changed and the operator's own promotion (one epoch, to the member a planned move sent FORCE to) does not explain it; `primaryHistoryKnown` is false from then on | read `status.replicas` (own and primary views) and the events; find what changed roles |
| `ReplicaDisconnected=True` | the primary does not show a replica connected (since when in the message); nothing is sent to it | fix the member's endpoint, network or instance; the operator acts once it is connected |
| `AutomaticRemedyOff=True` | a remedy the operator would send is off (`--allow-automatic-resync` / `--allow-automatic-rejoin`, or the group's `spec.resync.automaticRejoin`); the message names the replica, the primary's row, the suspend reason and the statements | run them, or turn the flag / opt-in on |
| `ReplicaSuspendedNotResumed=True` | suspended for a reason the operator never resumes: SUSPEND_FROM_USER / SUSPEND_FROM_RESTART (a fence or a person's act) or a redo/apply failure | a person decides; check disk and the error log for redo/apply |
| `ResyncFlapping=True` | a replica needed more than 3 remedy cycles in an hour; automatic action for it stopped | find why it keeps being suspended |
| `SeedLeaseReleased=True` | a rejoin held the seed Lease past 30 min; released so log backups run again | check the rejoin; its restore set is rebuilt from msdb |
| Blocked `CopyAheadOrDiverged` | RESTORE LOG said 4326 but the member's restore history does not show that file: its copy may be ahead of or diverged from the chain | compare the copy with the chain; rejoin by hand or re-seed |
| Blocked `StaleHoldsBeyondFork` | a returned stale primary (OFFLINE now) holds or may hold log beyond the fork; SET ROLE would discard it | save what is needed, then annotate `discard-stale-writes=<member>` |
| `ResyncNeedsRejoin=True` | the rounds did not resume a replica and the rejoin is not allowed (no backup location and no opt-in, opt-in above `reseedMaxSize`, `automaticRejoin=false`, primary not writable) or a rejoin step stalled | run the statements in the message, or configure `spec.backupCredential` / `spec.rejoinBackupDisk`, or set the switch |
| Blocked `RestoreChainGap` | a log backup between the replica's position and now is in no member's msdb | restore the missing log backups on the replica WITH NORECOVERY, then the rest of the chain; nothing is skipped by the operator |
| Blocked `TwoPrimaries` | two members report PRIMARY and the generation does not prove which one is legitimate (for example a FAILOVER run by hand) | follow the message: OFFLINE on the one that loses, about 16-20 s, SET ROLE, about 5 s, RESUME |

Manual recovery, corrected: after a forced failover, at once on EVERY other member (also one that
reports SECONDARY; a remaining secondary must not stay attached to the old primary):
`SET (ROLE = SECONDARY)`, wait until that member's error log shows its recovery completed and the
new primary shows it suspended (SUSPEND_FROM_PARTNER), then `ALTER DATABASE [db] SET HADR RESUME` on
that member; judge it only from the new primary's rows, and RESUME again if it is suspended later;
RESUME alone, or right after SET ROLE, does nothing; if it never resumes, rejoin it keeping its copy
(REMOVE REPLICA, DROP AVAILABILITY GROUP on it, RESTORE LOG of the regular log backups since its
position and a COPY_ONLY tail WITH NORECOVERY, ADD REPLICA with manual seeding, JOIN, SET HADR
AVAILABILITY GROUP); SET ROLE is refused with 41104 for
some seconds after OFFLINE (retry after about 20 s); done only when the new primary shows every
replica CONNECTED, SYNCHRONIZED and not suspended (with REQUIRED 1 it refuses writes, msg 988, until
one is).

### When a requested move starts (SQLOP-33)

- A move is refused (`PlannedMove` `Refused`, the request is kept and tried again every 30 s) while a
  SYNCHRONIZED copy besides the target does not answer its check: after OFFLINE the target is
  compared with that copy before FORCE_FAILOVER, so a move begun without it left the group with no
  primary and no address until the copy answered, then Blocked `TargetBehind`. Always on.
- `--max-moves-per-member` (default 0: no limit with one group worker; 2 with `--group-concurrency`
  above 1 or with `--group-move-priority`): a member takes part, as source or target, in at most
  that many moves between their start and the target observed PRIMARY. A further move waits
  (`PlannedMove` `Waiting`, request kept) and starts when one of them is past its promotion. A move
  Blocked for longer than its step bound (60 s) is not counted.
- `--group-move-priority` (default off) orders the group queue: groups without an address or whose
  primary is in question, moves up to their promotion, and the first
  `spec.failover.maxParallelRoleChanges` requested moves first (100); groups without a pass for 60 s
  (60; after 90 s, 100); waiting or refused requests and moves resynchronizing with their address published (50);
  everything else (0). With it a move's steps read again only the members they decide on (the source,
  the target, and the copies compared before FORCE_FAILOVER); the resynchronization reads every
  member. Metric: `sqlop_group_oldest_pass_seconds`.
- Not yet: a move off a member whose check is contended or failing does not start (the whole-instance
  check of that member holds the group, design 19 / queue-fix PR 2).

## 4.3 Draining a member

Trigger: `spec.members[].drain: true` or the preStop path (below).
1. Planned failover of every primary on the member, one group at a time per target member, up to the
   throttle.
2. Default (3 replicas): mark the member's replicas `promotable: false` (they will miss log while the pod is
   down); no SQL change. Standard mode: the same, then REQUIRED 0 on each such primary (Exposed).
3. `status.members[].draining = true`, `primaries = 0`. The pod may now stop.
4. Undrain (`drain: false` or the pod returns): every group's replica on the member must be SECONDARY and
   SYNCHRONIZED; then REQUIRED 1 on the primary, then `promotable: true`. Primaries do not move back until
   the next rebalance window (4.7).

preStop: the v0.46 hook that picks a target with `SELECT TOP 1` and issues `FAILOVER`
(`internal/controller/ag_helpers.go:69-98`) is removed. The new preStop calls the fence agent at
`localhost:8090/drain`; the agent sets annotation `sqlop.digitaldisruptors.tech/drain-requested=<time>` on the pod and
waits (up to `terminationGracePeriodSeconds: 600`) until the operator reports `primaries == 0` for the member.
If the operator does not answer in time the hook returns and SQL Server shuts down cleanly; the operator later
handles it as an unplanned failure. The preStop never runs role-changing SQL itself.

PodDisruptionBudget `maxUnavailable: 0` on the SQL pods blocks evictions (node drain, cluster autoscaler,
node upgrades). Node maintenance therefore goes through the operator drain. Whether OVH MKS node upgrades
wait for or override PDBs is [unverified]; T21 checks with a scratch node pool upgrade.

## 4.4 Losing a member for good, and restoring protection

### Default: Enterprise, 3 replicas per group
Every group still has two copies (primary + one synchronous secondary) and REQUIRED 1 is satisfied.
Nothing is urgent and there is no third node to re-seed onto anyway: the third copy comes back with the
member. If a second member is lost before that, the affected groups go Exposed (section 3.2). When a replacement node
is labelled `sqlop.digitaldisruptors.tech/member=X`, the pod starts with either its old PVC (catch-up from the log)
or an empty PVC (each group: `REMOVE REPLICA` then `ADD REPLICA` and automatic seeding, two at a time).

### Standard mode (2 replicas per group)
After member X is lost, about a third of the groups had their primary on X and now run on their former
standby, Exposed; another third had their standby on X and are Exposed too. The third member is free for
both kinds.

Timeline:
- 0 to `reprotectAfter` (default 30 min): wait. Most losses are reboots; a returning member with its PVC
  catches up from the log in seconds to minutes, far cheaper than re-seeding.
  The primary's log cannot truncate past what the lost replica still needs
  (`log_reuse_wait_desc = AVAILABILITY_REPLICA`). The operator watches log space and starts re-protection
  early for any group whose log is more than 70 % full.
- After `reprotectAfter`, per affected group (two seeds at a time per source member, heavy writers first):
  1. Status gen +1, transition `Reprotect`, `placement.members` replaces X with the third member Y.
  2. On the primary: `ALTER AVAILABILITY GROUP [ag] REMOVE REPLICA ON N'sqlop-tier1-X-0';`
  3. On Y: make sure no database or group of the same name exists. If a stale copy exists (from an earlier
     move), apply the stale-copy rule below first. Seeding fails with "database with name already exists"
     otherwise (incident 2026-10-12).
  4. On the primary: `ALTER AVAILABILITY GROUP [ag] ADD REPLICA ON N'sqlop-tier1-Y-0' WITH (ENDPOINT_URL = N'TCP://sqlop-tier1-Y-0.sqlop-tier1-hadr.sqlop.svc.cluster.local:5022', AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, FAILOVER_MODE = EXTERNAL, SEEDING_MODE = AUTOMATIC, SECONDARY_ROLE (ALLOW_CONNECTIONS = NO));`
  5. On Y: `ALTER AVAILABILITY GROUP [ag] JOIN WITH (CLUSTER_TYPE = EXTERNAL); ALTER AVAILABILITY GROUP [ag] GRANT CREATE ANY DATABASE;`
     then `SET (ROLE = SECONDARY)` if it shows RESOLVING.
  6. Take the seeding lease `sqlop-seed-<db>` (section 5.4) for the duration; watch
     `sys.dm_hadr_physical_seeding_stats` and `sys.dm_hadr_automatic_seeding`.
  7. When Y's database is SYNCHRONIZED: REQUIRED 1, then `promotable: true` for Y. Phase Healthy.
- When X comes back after its groups were moved away: for each group X still has locally, run
  `DROP AVAILABILITY GROUP [ag]` on X (allowed on any replica for EXTERNAL groups [verified: planned failover
  doc note]) and apply the stale-copy rule.

**Stale-copy rule.** A database copy left on a member that is no longer in its group: if ONLINE, set it
OFFLINE immediately (`ALTER DATABASE [db] SET OFFLINE WITH ROLLBACK IMMEDIATE`); if RESTORING, leave it.
Record it in `SQLInstanceSet.status.members[].staleCopies` with the generation it came from. It is
dropped automatically after 7 days, or earlier when the operator needs the name on that member for a join.
It can never hold a write that exists nowhere else: under the rules of section 3 a replica that left a group
was either not promotable or was the primary of an Exposed group that has itself been lost, in which case
the group is Blocked and no join happens without a human. Same-named ONLINE copies on the wrong instance
were a silent trap in October (test databases); this rule removes it.

## 4.5 Adding a database

`kubectl apply` a `SQLDatabaseGroup` (normally generated by the provisioning script).
`bootstrap.mode`:
- `New`: on the preferred primary `CREATE DATABASE [db]` (collation SQL_Latin1_General_CP1_CI_AS,
  today's 94 of 94 databases, `q11.out`), `ALTER DATABASE [db] SET RECOVERY FULL`, full `BACKUP DATABASE ... TO URL`
  (starts the log chain; required before joining a group [verified: prerequisites doc]).
- `RestoreFromURL`: RESTORE full/diff/logs from S3 WITH NORECOVERY, then RECOVERY (used by vault-style
  restores of a new tenant).
- `Adopt`: the database already exists ONLINE on the preferred primary (migration path, section 8).

Then:
```sql
-- on the primary
EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes';
CREATE AVAILABILITY GROUP [AG_OMS_X]
  WITH (CLUSTER_TYPE = EXTERNAL, BASIC,            -- BASIC on Standard only; omitted on Enterprise
        DB_FAILOVER = OFF, DTC_SUPPORT = NONE, AUTOMATED_BACKUP_PREFERENCE = PRIMARY)
  FOR DATABASE [OMS_X]
  REPLICA ON
    N'sqlop-tier1-b-0' WITH (ENDPOINT_URL = N'TCP://sqlop-tier1-b-0.sqlop-tier1-hadr.sqlop.svc.cluster.local:5022',
        AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, FAILOVER_MODE = EXTERNAL, SEEDING_MODE = AUTOMATIC,
        SESSION_TIMEOUT = 10, SECONDARY_ROLE (ALLOW_CONNECTIONS = NO)),
    N'sqlop-tier1-c-0' WITH (... same ...),
    N'sqlop-tier1-a-0' WITH (... same ...);      -- third replica: default mode only
-- on each secondary
EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes';
ALTER AVAILABILITY GROUP [AG_OMS_X] JOIN WITH (CLUSTER_TYPE = EXTERNAL);
ALTER AVAILABILITY GROUP [AG_OMS_X] GRANT CREATE ANY DATABASE;
-- if RESOLVING
ALTER AVAILABILITY GROUP [AG_OMS_X] SET (ROLE = SECONDARY);
```
Seeding runs with REQUIRED 0 (the group starts Exposed: it was a single copy anyway). After the first
secondary is SYNCHRONIZED:
`ALTER AVAILABILITY GROUP [AG_OMS_X] SET (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1);` then
`promotable: true` for it; the second secondary becomes promotable when it is SYNCHRONIZED too. Seeding of
the two secondaries counts against `maxConcurrentPerInstance` separately. Then logins (section 6), Service + EndpointSlice, NetworkPolicy client entries.

Placement is chosen as in section 1.3 if not given. The group creation does not wait for a window.

**Session timeout** (as built, SQLOP-18). `SESSION_TIMEOUT` on every replica of every group is the set's
`spec.failover.sessionTimeoutSeconds` (API default 10, accepted 5..600: SQL Server's documented minimum is 5
and its default 10, Microsoft advises 10 or more; 600 is the operator's own bound):
- CREATE AVAILABILITY GROUP and every ADD REPLICA of a rejoin carry `SESSION_TIMEOUT = n` in each replica's
  options.
- Drift correction, in steady state only (no transition in progress): the operator reads
  `sys.availability_replicas.session_timeout` for every replica in its snapshot of the primary; replicas of
  the group's placement that differ from the spec are set in one batch on the primary
  (`ALTER AVAILABILITY GROUP [ag] MODIFY REPLICA ON N'<pod>' WITH (SESSION_TIMEOUT = n)`, with the
  `external_cluster` session context; "supported only on the primary replica"). A spec change therefore
  reaches every existing group on its next reconcile (a set's spec change requeues its groups).
- Status: condition `SessionTimeout` on the SQLDatabaseGroup: True `Applied` when every replica shows the
  value, False `Applying` right after a statement, False `ApplyFailed` when SQL Server refused it (with a
  Warning event `SessionTimeoutFailed`; retried on the next pass; the group is not Blocked: it is a
  tuning setting), True `NotManaged` when the field is unset (an object stored without the API's
  defaulting: the operator sends nothing and SQL Server's default of 10 applies). Every change sends a
  Normal event `SessionTimeoutApplied` naming the old values.

## 4.6 Removing a database

Deleting a `SQLDatabaseGroup` is blocked by finalizer `sqlop.digitaldisruptors.tech/group` until the object carries
`sqlop.digitaldisruptors.tech/confirm-delete: <databaseName>` (exact name). Then:
1. Final `BACKUP DATABASE ... TO URL ... WITH COPY_ONLY, CHECKSUM` and `RESTORE VERIFYONLY FROM URL`.
2. EndpointSlice emptied; Service deleted; tenant login Secret deleted; logins disabled on all members.
3. On every secondary, then the primary: `DROP AVAILABILITY GROUP [ag]`.
4. Secondary copies (RESTORING): `DROP DATABASE`.
5. Primary copy: `deletionPolicy: Retain` -> `SET OFFLINE` and recorded as a stale copy (dropped after 30
   days); `Drop` -> `DROP DATABASE`.
6. Finalizer removed.
Deleting the CRD or the namespace therefore never drops a database: without the confirmation annotation
the finalizer holds.

## 4.7 Rebalancing to the preferred layout

A group not on its `preferredPrimary` has condition `AtPreferredPrimary=False`. The rebalancer moves it back
only:
- inside a `maintenance.windows` entry (default proposal: Saturday 06:00-10:00 UTC, i.e. 01:00-05:00 US
  Eastern; owner decision Q3), or on an explicit annotation `sqlop.digitaldisruptors.tech/rebalance-now=<RFC3339>`
  less than 1 hour old set by a person;
- one group at a time per target member, at most `maxPrimaryMovesPerWindow`;
- only when both replicas are SYNCHRONIZED and promotable, no seeding or backup lease is held, and the
  instance set is not rolling out.
Never automatically during business hours. After re-protection (4.4) the operator also proposes a new
`placement` (written to a status field `proposedPlacement`), but applies it only through this path.

## 4.8 Image upgrade

Edit `SQLInstanceSet.spec.image` (digest). The staged rollout of section 1.2 runs inside the maintenance
window: per member, drain primaries, mark its replicas not promotable (Standard mode: also REQUIRED 0), delete pod, wait for SYNCHRONIZED,
restore REQUIRED 1, next member. Version rule from section 1.2. After the last member: rebalance in the same
window if time remains. Rollback = set the old digest; the same procedure runs (a database that was already
upgraded internally by the newer build cannot be opened by an older one [unverified for a CU-to-CU
change; T21 checks a downgrade inside one major version]). The FTS image is built per base digest; the
full-text check from section 8.4 runs after each member.

## 4.9 A member that never becomes healthy (rollout blocked)

**As built in SQLOP-4:** the staged rollout restarts a member only through the gated step approved by
`Coordinator.PrepareRestart`. If the member that still runs an outdated revision is also the only unhealthy
member (typical case: a bad image, then the owner reverts it), the rollout cannot proceed, because its gate
needs every member healthy. The operator then deletes nothing. It sets condition `RolloutBlocked`, reason
`MemberUnhealthy`, naming the member, since when it is unhealthy, the revision it runs, the target revision
and the manual step (confirm the member holds no primary, then `kubectl -n <ns> delete pod <pod>`), and emits
one Warning event per new blocked state. After the manual delete the rollout continues.

**Automatic recovery belongs to SQLOP-6** (decided in the SQLOP-4 review, 2026-11-18). Rules (R2):
- the decision goes through `Coordinator.PrepareRestart`; the coordinator knows a member's primaries from
  each group's own recorded generation and primary (`SQLDatabaseGroup.status`), never from a peer's
  `sys.dm_hadr_availability_replica_states`, which on a secondary shows only local information, so an
  unreachable primary would read as 0;
- the member must be unhealthy for a sustained period (not one failed probe), and must never have been
  healthy at its current revision;
- an unknown primary count is never read as zero.

**Endpoint repair (R3, for SQLOP-5/6):** repair a member's mirroring endpoint for at most one member per
reconcile, and only when the other members are healthy. SQLOP-4 already never alters the endpoint of a
member that holds primaries, whose primary count is unknown, or that is listed as fenced
(`sqlop.digitaldisruptors.tech/endpoint-fenced`), and reports the drift as condition `EndpointDrift`.

