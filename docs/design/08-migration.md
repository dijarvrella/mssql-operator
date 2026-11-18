# 8. Migration from OMS_AG, one tenant at a time

Side by side: the new tier runs next to `sql-ag`; OMS_AG, its two pods and the v0.46 operator are not
modified except for removing a moved database from OMS_AG at its cutover. They remain the way back until empty.

## 8.1 Overview

```mermaid
flowchart LR
  subgraph old[sql-ag namespace, v0.46]
    L[oms-ag-listener] --> P0[(oms-ag-1 primary<br/>OMS_X in OMS_AG)]
  end
  S3[(S3 backups<br/>_sqlbackup/OMS_X/)]
  P0 -- full/diff/log every 15 min --> S3
  subgraph new[sqlop namespace]
    NB[(member b: OMS_X RESTORING<br/>follows the log chain)]
    NC[(member c: OMS_X RESTORING<br/>follows the log chain)]
    NA[(member a: OMS_X RESTORING<br/>follows the log chain)]
  end
  S3 -- restore WITH NORECOVERY --> NB
  S3 -- restore WITH NORECOVERY --> NC
  S3 -- restore WITH NORECOVERY --> NA
```

At cutover the old copy takes a tail-log backup WITH NORECOVERY (becomes RESTORING, cannot be written),
the three new copies apply it, b (the preferred primary) recovers, the group is created with a and c joined, and the tenant switches address and
login. After cutover the new primary's log backups continue the same log chain, so they can be restored onto
the old copy: reverse log shipping is the rollback path.

## 8.2 SQLDatabaseMove

```yaml
apiVersion: sqlop.digitaldisruptors.tech/v1alpha1
kind: SQLDatabaseMove
metadata: {name: move-oms-skoolkraft, namespace: sqlop}
spec:
  group: oms-skoolkraft              # target SQLDatabaseGroup (bootstrap.mode Adopt, seeding.mode Manual)
  source:
    host: oms-ag-listener.sql-ag.svc.cluster.local
    availabilityGroup: OMS_AG
    credentialsSecretRef: {name: sqlop-legacy-sa}   # read + REMOVE DATABASE + tail backup only
    backupURLPrefix: s3://s3.us-east-va.io.cloud.ovh.us/squiderp-oms-attachments/_sqlbackup/OMS_SkoolKraft/
  cutover: false                     # set to true by the person running the wave
  rollbackWindow: 168h
  reverseShipping: true
status:
  phase: Following    # Pending | Restoring | Following | ReadyForCutover | CuttingOver | Verifying | Done | RollingBack | RolledBack | Failed
  lastRestoredBackup: log_20261117T2045.trn
  lagSeconds: 340
  cutover: {stoppedAt, tailBackup, recoveredAt, switchedAt, writeOutageSeconds}
  verification: {...}
```

The move controller (SQLOP-9) does the SQL steps; the person running the wave does the application steps
with the existing cutover scripts (`k8s/scripts/cutover/run-window.sh`, `parity-check.sh`), adapted.

## 8.3 Per tenant, before the stop (days ahead, no customer impact)

1. Create the `SQLDatabaseGroup` (`bootstrap.mode: Adopt`, `seeding.mode: Manual`) and the move. The
   operator creates logins (6.2) and the Service with an empty EndpointSlice.
2. On all three members (default mode; the two placement members in Standard mode): `RESTORE DATABASE [OMS_X] FROM URL = N'<latest full>' WITH NORECOVERY, CHECKSUM, MOVE ...`
   (file list from `RESTORE FILELISTONLY`), then the latest differential WITH NORECOVERY, then every log backup
   after it WITH NORECOVERY, in LSN order (`RESTORE HEADERONLY` checks `FirstLSN`/`LastLSN` continuity).
3. Following: every new 15-minute log backup is applied on every pre-seeded member within a few minutes (the move
   controller lists the S3 prefix every minute). `lagSeconds` is the age of the last applied log backup.
4. ReadyForCutover when all copies are within one log backup of the source and no chain break was seen.

## 8.4 The stop (cutover), per tenant

| # | Step | Who | Expected time [estimate] |
|---|---|---|---|
| 1 | Announce; suspend the tenant's vault-refresh and refresh CronJobs | person | before |
| 2 | Scale tenant workloads to 0 (api, web, worker, globalapi, android, quickbooks, CronJobs); ECP channels for that tenant paused | person / script | 30-60 s |
| 3 | On the old primary: KILL remaining sessions in OMS_X (shared `sa` login, so per-session) | move controller | seconds |
| 4 | Apply the latest scheduled log backup on all new copies | move controller | seconds |
| 5 | On the old primary: `ALTER AVAILABILITY GROUP [OMS_AG] REMOVE DATABASE [OMS_X];` (old secondary copy becomes RESTORING) | move controller | seconds |
| 6 | On the old primary: `BACKUP LOG [OMS_X] TO URL = N'.../tail_<ts>.trn' WITH NORECOVERY, CHECKSUM, COMPRESSION;` (old copy becomes RESTORING: no writes possible) | move controller | seconds (15 min of log at most, ~0.1-1 GB) |
| 7 | On members a and c: `RESTORE LOG ... tail WITH NORECOVERY`; on member b: `RESTORE LOG ... tail WITH RECOVERY` | move controller | seconds |
| 8 | Group creation with a and c joined manually (`CREATE AVAILABILITY GROUP ... SEEDING_MODE = MANUAL`; on each `JOIN`, then `ALTER DATABASE [OMS_X] SET HADR AVAILABILITY GROUP = [AG_OMS_X]`), wait SYNCHRONIZED, REQUIRED 1. If one join fails, automatic seeding for that replica (Shell-HQ 66 GB ~5 min); the group is protected as soon as one secondary is SYNCHRONIZED, and Exposed (writes allowed) only if both joins fail. | operator | seconds to minutes |
| 9 | Full-text check: a `CONTAINS` query per catalog; `ALTER FULLTEXT CATALOG [c] REBUILD` if it fails. Same engine version on both sides, so no rebuild is expected (the rebuild was needed for 2022 backups on 2025) [unverified]. | move controller | seconds |
| 10 | EndpointSlice set; operator writes `oms-sql-login` Secret | operator | seconds |
| 11 | Tenant values: `sql.secretName: oms-sql-login` (host + login); Argo sync; scale up | person | 1-3 min |
| 12 | Verify (8.5) | person + script | 2-5 min |
| 13 | `BACKUP DATABASE ... TO URL WITH CHECKSUM` (new full as a clean base, not blocking) | backup job | background |

**Expected stop: 5-10 minutes per tenant**, dominated by scaling the application down and up and by
verification, not by SQL [estimate].

What could make it long:
- A long-running transaction on the old copy at step 3-6 (rollback before the tail backup completes).
- A missing or broken log backup in the chain (step 2 of 8.3 or 8.4 step 4): then a fresh full backup and
  restore is needed (20 GB ~12 min backup per the October notes, plus restore), so check continuity before
  starting the stop.
- The old `sql-ag-log-backup` job running at the same minute (it skips databases not ONLINE in the group;
  confirm it skips a RESTORING one; avoid minutes :14-:16, :29-:31, :44-:46, :59-:01 as today).
- Join failure leading to automatic seeding for a large database.
- Application start-up (cold navigation, migrations on start).
- A right missing for the tenant login (step 12 catches it; then fix the role and retry, or roll back).

## 8.5 Verification before declaring the tenant done

- Health endpoints of all tenant workloads; a scripted login + read + write through the UI API.
- `parity-check.sh`: row counts of key tables against the tail-time snapshot.
- Login isolation proof: the tenant login cannot open another tenant's database; `sa` is not used by any
  session of the tenant (`sys.dm_exec_sessions` by `login_name`).
- The next log backup of the database succeeds on the new tier; `status.lastLogBackup` updates.
- Exporter and alerts show the new group; the group condition `Protected=True`.

## 8.6 Rollback rules

- **Before step 11 (no tenant writes on the new tier):** restore the old copy with `RESTORE DATABASE [OMS_X] WITH RECOVERY`
  on the old primary, `ALTER AVAILABILITY GROUP [OMS_AG] ADD DATABASE [OMS_X]` (old secondary re-seeds or
  rejoins), scale up with the old values. No data loss.
- **After step 11, within `rollbackWindow`:** the move controller has been applying the new tier's log backups
  onto the old copy (RESTORING) since cutover. Rollback: stop the tenant, tail-log backup on the new primary
  WITH NORECOVERY, apply it to the old copy WITH RECOVERY, re-add to OMS_AG, switch values back. No data loss.
  This works because the new database is a restore of the old one, so the log chain is shared [verified:
  standard log shipping role reversal; T-MIG in section 10 proves it on our setup].
- **Decision rule:** roll back if verification fails and cannot be fixed within 30 minutes, or on any
  data-integrity doubt. Never fix forward by writing to both copies.
- After `rollbackWindow`: reverse shipping stops; the old copy is dropped from OMS_AG instances (it is
  RESTORING, so not a silent trap) after a final check.

## 8.7 Waves

| Wave | Tenants | Why |
|---|---|---|
| 0 | the 3 GOV-19 test databases (or synthetic copies) | rehearse every step, including rollback after write |
| 1 | 5 small quiet tenants (e.g. MK-Salon, Goodease, EchoTiles, Drimmers, EasternTableTop, all < 1 GB, ~0 % CPU) | low risk |
| 2-5 | 10-15 tenants each, small to medium, mixed placement | build routine |
| 6 | ZubiiKids alone | 17 % of writes, largest log flush share |
| 7 | Shell-Headquarters alone (and the other Shell databases in the same evening, since Shell HQ and stations exchange messages) | 16 % of writes, largest database |
| 8 | SkoolKraft alone | 15 % of writes |
| 9 | ECPuller_K8s_Production and -2 | highest CPU share (6.8 %), shared by many tenants; already use their own logins |
| 10 | the rest, including OMS_Production, OMS_Environment | |

At most 5 tenants per evening outside heavy waves (same as the owner's cutover standard of waves of up to 5).
Heavy writers get their own evening and the placement puts them on different primaries.

## 8.8 What references the old listener and must be re-pointed

From `_work/gov-127/sql-live/repo-grep.txt` (k8s repo; counts are matching lines):

| Area | Files | Change |
|---|---|---|
| Backups | `platform/sql-ag/maintenance-cronjobs.yaml` (full, diff, log, retention, verify), `platform/sql-restore-verify/*`, `platform/backups/*` | New CronJobs in `sqlop` iterating groups (5.4); the old ones keep running for OMS_AG until it is empty |
| Monitoring | `platform/monitoring-exporters/mssql-exporter.yaml`, `platform/monitoring/sql-ag-alerts.yaml`, `sql-ag-backup-alerts.yaml`, `k8s-state-reporter.yaml`, `monitoring-stack-alerts.yaml`, `platform-data-capacity-alerts.yaml`, `platform/argocd/bootstrap-apps/monitoring-*.yaml` | One exporter target per member (pod IPs via the headless Service); alerts on group conditions (`Protected`, `Ready`, `Blocked`, `lastLogBackup` age, `exposedSince` age) |
| Ops tools | `platform/ops-executor/*` (10+ references), `platform/devaccess/*`, `platform/cert-distributor/*`, `platform/logging/alloy-values.yaml`, `platform/descheduler/values.yaml` | Point at the group Service per tenant; add the namespaces to `SQLInstanceSet.spec.network.clients` |
| Provisioning and cutover scripts | `scripts/provision-tenant.sh`, `migrate-tenant.sh`, `decommission-tenant.sh`, `restore/restore-sql.sh`, `restore/_common.sh`, `cutover/*.sh`, `ecp-*.sh` | Provisioning creates a `SQLDatabaseGroup`; decommission deletes it with the confirm annotation; restores target the group's primary through its Service |
| Tenant chart | `apps/charts/oms/values.yaml`, templates `cronjob-refresh.yaml`, `job-backup.yaml`, `job-migrate.yaml`, `networkpolicy*.yaml`, `rbac-refresh-reporter.yaml`, `files/fulltext-rebuild.sh`; `apps/tenants/*/values.yaml` (83 tenants) | New value `sql.secretName`; NetworkPolicy egress to `sqlop` pods instead of `sql-ag` pods; refresh and FTS scripts use the tenant login and Service |
| ECP | `apps/ecp/production-2/values.yaml`, `platform/ecp/*`, `apps/charts/ecp/ci/applier-test.sh` | Per group Service |
| Vault refresh | the 49 vault-refresh CronJobs and `scripts/cutover/ag-refresh-slots.sh` | Refresh restores into a group: restore on the primary, then re-join the standby. The global restore throttle (max 2) stays. |

## 8.9 Retiring the old operator safely

v0.46 hazards: its CR owns the StatefulSet, Services and ConfigMap by controller reference
(`sqlserveravailabilitygroup_controller.go:316, 334, 383`), so deleting the CR deletes the pods and the
listener; if its status is ever lost, `bootstrapAG` runs again (`:199-214`) and, when secondaries do not
converge in 10 minutes, calls `dropAGOnAllReplicas` (`:887-913`, `:988-1007`). Deleting the CRD deletes all
its CRs and therefore everything they own.

Sequence, only after OMS_AG holds no database and every rollback window is closed:
1. Move or retire the standalone databases on the old instances (3 GOV-19 test databases, leftovers listed in
   `topology.txt`).
2. Final COPY_ONLY backups of anything left on either old instance; record the list.
3. Scale the v0.46 operator Deployment to 0. From here no code of v0.46 runs, so no bootstrap or drop path.
4. `kubectl -n sql-ag patch sqlserveravailabilitygroup oms-ag --type=merge -p '{"metadata":{"finalizers":[]}}'`
   (its finalizer issues no SQL, `internal/controller/ag_helpers.go:29-34`), then
   `kubectl -n sql-ag delete sqlserveravailabilitygroup oms-ag --cascade=orphan`. StatefulSet, Services and
   ConfigMap stay.
5. Stop the old pods: `kubectl -n sql-ag scale statefulset oms-ag --replicas=0`. Keep the PVCs (reclaim policy
   Retain) for 30 days.
6. Delete `oms-ag-listener`, `oms-ag-readonly`, the headless Service and the old CronJobs once the exporter,
   alerts and jobs show no connection to them for 7 days.
7. Remove the v0.46 Deployment, RBAC and webhook config; delete the `sql.mssql.microsoft.com` CRDs last.
8. Never re-create or `kubectl replace` the old CR at any point (a status-less CR re-runs bootstrap).

## 8.10 As built (SQLOP-9, `internal/move`)

**API.** `SQLDatabaseMove` (`api/v1alpha1/sqldatabasemove_types.go`, short name `sqlmove`), in the SQL
namespace next to its `SQLInstanceSet`:

| Field | Meaning |
|---|---|
| `instanceSet`, `databaseName` | target set; the new copies keep the source name (immutable) |
| `source.host`, `source.port`, `source.availabilityGroup`, `source.historyHosts` | the source primary (listener), its group (`OMS_AG`), the other old instances whose msdb history is merged |
| `source.credentialsSecretRef` | `{name, usernameKey, passwordKey}`: a Secret in the SQL namespace, read by name through the Role `config/sql-namespace-rbac/move-source-role.yaml` (get on the named Secret only) |
| `backup.urlPrefix` | `s3://...` (FROM URL, credential = the set's `spec.backupCredential`, checked) or an absolute directory (FROM DISK; used by CI) |
| `backup.historyDays` | bound of the history read (default 15) |
| `group` | `name`, `create` (default true), `members`, `preferredPrimary`, `availabilityGroupName`, `requiredSynchronizedSecondaries`, `service`, `login` |
| `preSeed` | start / pause pre-seed |
| `cutover` | `requested`, `windowStart`, `windowEnd`, `requestedBy` (CEL: all three required with `requested`), `tenantStopped` (the marker), `maxLagSeconds` (1200), `groupReadyTimeoutSeconds` (900) |
| `allowSourceTailLogBackup` | the switch for every cutover statement on the source |
| `rollback` | `requested`, `allowSourceRecovery` (switch for every rollback statement on the source), `reason`, `newTierBackupURLPrefix` |
| `finalize` | mark complete; status lists the clean-up (nothing is dropped) |
| `fullTextRebuild` | `Auto` (CONTAINS probe per catalog, rebuild on error), `Always`, `Never` |
| `minFreeGiB`, `verification` | disk reserve (5); tables to compare (default the 20 largest), checksum up to 200,000 rows |

Annotations (keys under the API group's prefix): `retry` (new value: retry a step that failed three
times, reset member failure counters), `reset-chain` (new value: clear a recorded chain break),
`confirm-delete` (delete a move during a cutover or rollback). Phases: Pending, Restoring, Following,
ReadyForCutover, CuttingOver, CutOver, RollingBack, RolledBack, Finalized, Blocked, Invalid.
Conditions: Valid, ReadyForCutover, Blocked, Cutover, TenantMayStart, Rollback.

**Chain discovery: from the source's msdb, not from an S3 listing.** One bounded read per minute per
source instance (`internal/move/tds.go` `historySQL`): `msdb.dbo.backupset` rows of the database
finished in the last `historyDays` days (index on `backup_finish_date`), the newest non-copy-only full,
its differentials, and log backups above the slowest member's position, at most 1,000 log rows, with
`LOCK_TIMEOUT 5000`. Why: msdb has the LSNs, the family GUID and the device names directly; an S3
listing needs an S3 client and credential in the operator (it has none, by design) and a `RESTORE
HEADERONLY` per file to learn LSNs. msdb is per instance, so after a failover of the old group the
history is split; `source.historyHosts` merges the other instances (a host that does not answer makes
a gap a temporary condition, not a recorded break). Every backup must be in the source's family and
under `backup.urlPrefix`; anything else is a chain break.

**Pre-seed** (`preseed.go`): per member and at most one statement at a time: full (`RESTORE
FILELISTONLY` for the MOVE clauses into the member's default data and log directories, disk budget
from `sys.dm_os_volume_stats` minus other moves' reservations, then `RESTORE DATABASE ... WITH
NORECOVERY, CHECKSUM, MOVE ...`), the newest differential of that full, then each log containing the
member's position (`FirstLSN <= point < LastLSN`) WITH NORECOVERY; a log starting beyond the point is
a chain break: recorded (`status.chainBreak`), pre-seed stops, nothing is skipped. The member's
position is read from its own `msdb.dbo.restorehistory` (restores of the family since the chain
started), so an operator restart in the middle of a RESTORE loses nothing: the statement is simply
sent again. The member's clock is recorded before the full restore; a same-named database created
before that is never restored over (`StaleCopy`), and only the move's own copy is restored over
(`REPLACE`) after an interrupted full or a chain reset. Full and differential restores take a slot from
the same per-member seeding slot Leases as automatic seeding (`maxConcurrentPerInstance`); the
in-process bound is 4 statements per member over all moves. Status per member: last applied backup
and LSN, lag behind the source's last log backup, pending backups and bytes, measured restore rate and
expected catch-up time.

**Long statements.** RESTORE and BACKUP statements run outside the reconcile (an in-process
runner, one statement per member and move) on their own connection, which has no per-read
timeout (go-mssqldb's `connection timeout` caps every read and would cut a RESTORE that sends
nothing for minutes). Each is bounded explicitly: 15 min plus the backup's size at a floor rate of
5 MiB/s (a 67 GB full: about 3.9 h), 12 h at most; tail-log backups and recoveries 1 h. Every
statement allowed more than 5 minutes is watched from a second connection
(`sys.dm_exec_requests.percent_complete` of its session every 30 s) and cancelled when the progress
has not moved for 15 minutes, so a stalled restore surfaces as a failure long before its bound.

**Cutover** (`cutover.go`), only with `cutover.requested` inside the window, the source switch on,
pre-seed ReadyForCutover (every member Following within `maxLagSeconds`), no chain break (and, for
`group.create=false`, the group matching: same set and database, preferred primary, seeding Manual,
Adopt). Each step is recorded before it runs and judged from what it observes, so it resumes after an
operator restart at any point:

| Step | What happens | Verified by |
|---|---|---|
| WaitTenantStopped | waits for `cutover.tenantStopped`; refuses while the source shows sessions in the database (`sys.dm_exec_sessions` by database plus `sys.dm_tran_locks`); kills nothing | 0 sessions, source ONLINE, primary of `source.availabilityGroup` |
| CatchUp | fresh history; every member applies every log backup that exists | every member at the source's last log LSN |
| Capture | row counts (and checksums of small tables) on the source | sessions still 0 |
| RemoveFromSourceGroup | source statement 1 | the source reports the database in no group |
| TailLogBackup | device recorded first, then source statement 2 | the backup is in the source's msdb, the source copy is RESTORING |
| ApplyTail | members restore up to and including the tail WITH NORECOVERY | every member at the tail's last LSN |
| Recover | `RESTORE DATABASE ... WITH RECOVERY` on the preferred primary only | it is ONLINE; the others stay RESTORING |
| Group | creates the `SQLDatabaseGroup` (Adopt, seeding Manual, label `move`) or uses the referenced one | Healthy, Ready, Protected, every member joined and SYNCHRONIZED, client address set |
| FullText | probe or rebuild per catalog on the primary | statements succeed |
| Login | waits for `LoginsReady`, connects as the active tenant login (operator credential Secret) | `DB_NAME()` and `db_owner` |
| Verify | counts and checksums on the new primary vs Capture | all equal; group still Protected |
| Publish | the group's EndpointSlice points at the primary | `stoppedAt`, `publishedAt`, `writeOutageSeconds` recorded; `TenantMayStart=True` |

A failed statement step is retried at most 3 times, then waits for the `retry` annotation. Before the
first source statement, withdrawing `cutover.requested` or the window ending aborts back to following.

**Group adoption path** (checked, not changed): `internal/group` bootstrap Adopt accepts an ONLINE
FULL-recovery database on the preferred primary; with seeding Manual the RESTORING copies on the
other members are accepted by the stale-copy rule and joined with `JOIN` + `ALTER DATABASE ... SET
HADR AVAILABILITY GROUP` without seeding. One open point: bootstrap refuses `NoLogChain` when
`sys.database_recovery_status.last_log_backup_lsn` is NULL; whether it is set right after `RESTORE
... WITH RECOVERY` of a restored chain is what the real-SQL test shows [unverified]. Only one exported
helper was added there: `group.ActiveLoginCredential` (reads the keys the group writes; no behaviour
change).

## 8.11 Statements on the source and their switches

| # | Statement | Where | Switch | Effect on the old tier |
|---|---|---|---|---|
| 1 | `ALTER AVAILABILITY GROUP [OMS_AG] REMOVE DATABASE [db];` | source primary, cutover | `allowSourceTailLogBackup` | the database leaves OMS_AG; the primary copy stays ONLINE; the old secondary's copy stays RESTORING (unprotected from here) |
| 2 | `BACKUP LOG [db] TO URL/DISK = N'<prefix>/<db>_tail_<ts>_<n>.trn' WITH NORECOVERY, CHECKSUM, COMPRESSION;` | source primary, cutover | `allowSourceTailLogBackup` | the source copy becomes RESTORING: nothing can write it; needs exclusive access, so it also fails while any session uses it |
| 3 | `RESTORE LOG [db] FROM URL/DISK = N'<new-tier log>' WITH NORECOVERY, CHECKSUM;` (repeated) | source primary, rollback after recovery | `rollback.allowSourceRecovery` | the source copy follows the new tier's log; stays RESTORING |
| 4 | `RESTORE DATABASE [db] WITH RECOVERY;` | source primary, rollback | `rollback.allowSourceRecovery` | the source copy is ONLINE and writable again |
| 5 | `ALTER AVAILABILITY GROUP [OMS_AG] ADD DATABASE [db];` | source primary, rollback (only if the move removed it) | `rollback.allowSourceRecovery` | back in OMS_AG on the primary; the old secondary must rejoin by hand (restore the backups since the removal there, `SET HADR AVAILABILITY GROUP`) or be re-seeded |

Every other source access is a read (`msdb.dbo.backupset` / `backupmediafamily`, `sys.databases`,
`sys.dm_exec_sessions`, `sys.dm_tran_locks`, `msdb.dbo.restorehistory` during a rollback, and the
verification counts in the database). There is no `KILL` (design 8.4 step 3 had one; see divergences).
The switches are checked when the step starts and again inside the statement's closure.

## 8.12 Where the tenant is after a failure

| Failure at | Source copy | Member copies | Where the tenant is | What a person sees |
|---|---|---|---|---|
| pre-seed (any) | ONLINE in OMS_AG | RESTORING, partial | old tier, untouched | phase Blocked/Restoring, member message (ChainBroken, StaleCopy, InsufficientSpace, ...) |
| WaitTenantStopped, CatchUp, Capture | ONLINE in OMS_AG | RESTORING | old tier; restart the pods with the old values | CuttingOver, Blocked `TenantSessions`/`MemberBlocked`/...: "on the old tier, unchanged" |
| RemoveFromSourceGroup failed | ONLINE in OMS_AG | RESTORING | old tier | `StepFailed` "on the old tier, unchanged" |
| after Remove, Tail failed | ONLINE, outside OMS_AG | RESTORING | old tier (unprotected); rollback re-adds | `StepFailed` "on the old tier; ... tail-log backup did not complete" |
| ApplyTail or Recover failed | RESTORING | RESTORING | nowhere writable (no loss: the tail is in the store) | "nowhere writable"; way back = rollback (statement 4, 5); way forward = retry |
| Group, FullText, Login, Verify, Publish | RESTORING | one ONLINE (preferred primary), others RESTORING or joined | new tier only, tenant not started | "on the new tier only"; `GroupNotReady` / `VerificationFailed` / `StepFailed`; rollback available |
| CutOver | RESTORING | group Healthy and Protected | new tier | `TenantMayStart=True` with the Secret and the address |
| rollback, before the group is deleted / tenant stopped | RESTORING | one ONLINE | new tier | `WaitingForGroupDeletion` / `WaitingForTenantStop` / `TenantSessions` |
| rollback, new-tier tail failed | RESTORING | one ONLINE | new tier | `StepFailed` "on the new tier" |
| rollback, after the new-tier tail | RESTORING (catching up) | all RESTORING | nowhere writable; manual forward: `RESTORE DATABASE [db] WITH RECOVERY` on the new primary | "nowhere writable" with both manual ways |
| RolledBack | ONLINE (in OMS_AG when it was) | RESTORING | old tier | `Rollback=False Done` |

The envtest suite asserts after every pass that at most one copy is writable (ONLINE and in no group
or its primary).

## 8.13 Divergences from 8.2-8.6

1. Chain discovery reads msdb on the source, not an S3 listing (above); no `RESTORE HEADERONLY` per
   file: SQL Server's own LSN checks on `RESTORE LOG` (4305/4326) back the msdb plan.
2. No `KILL` of tenant sessions (8.4 step 3): the move waits for the marker and refuses while sessions
   remain. The person (or the cutover script) stops the clients.
3. The group is created at cutover, after recovery (8.3 step 1 created it before pre-seed). A group
   created before is accepted (`group.create=false`) if it matches.
4. The client address is published by the group controller as soon as the group is healthy; the move's
   "publish" is the verified go signal (`TenantMayStart`), not the address write.
5. No continuous reverse log shipping during `rollbackWindow` (8.2 `reverseShipping`, 8.6): the rollback
   after recovery applies the new tier's log backups to the source when it runs. The longer after the
   cutover, the longer it takes; it needs the new tier's log backups (the platform backup job, not part
   of this item) to be readable by the source (`rollback.newTierBackupURLPrefix`, credential on the
   source). No `rollbackWindow` field: `finalize` closes it by the person's decision.
6. The rollback after recovery needs the person to delete the `SQLDatabaseGroup` first (confirm
   annotation): the operator is not allowed to delete groups (RBAC test).
7. A join failure is not repaired by automatic seeding (8.4 step 8): the move reports `GroupNotReady`
   and acts on nothing.
8. The old secondary of OMS_AG is never written by the move; after a rollback it must rejoin by hand.
9. Backups to a directory (`FROM DISK`) are supported next to URLs, for CI and shared volumes; same
   code path.

Not built: continuous reverse shipping, an automatic rejoin of OMS_AG's old secondary, the platform
items of 9.9 (backup CronJobs for groups, exporter, alerts, chart values), and a metric for the stop.

## 8.14 Runbook: one tenant

Before the evening (days ahead):
1. Check the instance set holds the backup credential for the prefix (`kubectl -n sqlop get sqlinstanceset
   production -o jsonpath='{.spec.backupCredential.url}'`) and the source Secret is named in
   `config/sql-namespace-rbac/move-source-role.yaml` (applied).
2. Check no same-named database exists on the members (`SELECT name, state_desc FROM sys.databases`);
   drop stale copies by hand after a copy-only backup.
3. Apply the move (sample `config/samples/sqlop_v1alpha1_sqldatabasemove.yaml`) with `preSeed: true`.
4. Watch `kubectl -n sqlop get sqlmove` until `ReadyForCutover`; `status.members[*]` shows lag, pending
   bytes and expected catch-up. A `ChainBroken` condition stops here: take a new full backup on the
   source and set the `reset-chain` annotation.

The stop:
5. Announce; suspend the tenant's refresh CronJobs; avoid the old log-backup minutes (:14-:16, ...).
6. Patch the move: `cutover.requested: true`, `windowStart`/`windowEnd`, `requestedBy`,
   `allowSourceTailLogBackup: true`. The move goes `CuttingOver`, step `WaitTenantStopped`.
7. Scale every tenant workload to 0, pause its ECP channels; then set `cutover.tenantStopped: true`.
   If `TenantSessions` shows, find the sessions on the old primary and stop their clients.
8. Watch the steps; `stoppedAt` is the tail-log backup. On `GroupNotReady`, `VerificationFailed` or
   `StepFailed`, decide within 30 minutes: fix and set the `retry` annotation, or roll back (step 11).
9. At `CutOver` (`TenantMayStart=True`), switch the tenant's values to `sql.secretName: oms-sql-login`,
   Argo sync, scale up; run the health and parity checks (8.5).
10. Record `status.cutover.writeOutageSeconds` and the tenant's own stop in the wave log.

The way back (until finalize):
11. Set `rollback.requested: true` and `rollback.allowSourceRecovery: true`. After recovery on the new
    tier: scale the tenant to 0 (marker stays true), set `confirm-delete` on the group and delete it;
    the move takes the new copy back WITH NORECOVERY, ships its log to the source, recovers the source and
    re-adds it to OMS_AG. At `RolledBack`, start the tenant with the old values and re-join or re-seed the
    old secondary.

After the rollback window:
12. Set `finalize: true`; `status.cleanup` lists the copies a person may drop (the RESTORING source copy
    and its old secondary, or after a rollback the members' copies and the empty availability group).
