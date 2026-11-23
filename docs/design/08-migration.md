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

- **Before step 11 (no tenant writes on the new tier):** the old copy may be recovered ONLY when no new-tier
  copy is writable: first, on EVERY member, `SELECT d.state_desc, ISNULL(ars.role_desc, N'') FROM sys.databases d
  LEFT JOIN sys.dm_hadr_availability_replica_states ars ON ars.group_id = (SELECT group_id FROM
  sys.availability_databases_cluster WHERE group_database_id = d.group_database_id) AND ars.is_local = 1 WHERE d.name =
  N'OMS_X';` must show no row with `ONLINE` and (no group or role `PRIMARY`). If a member copy was recovered, it is taken
  back first (remove it from its group, `BACKUP LOG ... WITH NORECOVERY` on it, apply that backup to the old copy); the
  move's rollback does this in that order and refuses otherwise (8.12, 8.14). Only then `RESTORE DATABASE [OMS_X] WITH
  RECOVERY` on the old primary; a person (never the operator) then runs `ALTER AVAILABILITY GROUP [OMS_AG] ADD DATABASE [OMS_X]` (old secondary re-seeds or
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
| `source.endpoint`, `source.availabilityGroup` | an entry of the operator's source allowlist, and the source group (`OMS_AG`); immutable once the source is pinned (CEL) |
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

**Source allowlist (G7).** The address, port, history hosts, credential Secret and certificate pin of a
source come from the operator flag `--move-sources-file` (YAML `sources: [{name, host, port, historyHosts,
credentialsSecret: {namespace, name, usernameKey, passwordKey}, certificateSHA256, historyCertificateSHA256}]`),
a file mounted from a ConfigMap in `sqlop-system` that only cluster admins write. Default empty: the move controller
then reads and writes no old-tier instance (`Blocked SourceNotAllowed`). A move names an entry and nothing else, so
whoever may create a move cannot point the old tier's `sa` credential at another address. Create rights on
`sqldatabasemoves` are for cluster admins only (the operator's RBAC grants no create; no aggregated role grants it).
TLS: SQL Server in a pod presents a self-signed certificate, so there is no chain to verify; with
`certificateSHA256` the connection pins the server certificate (SHA-256 of the DER) in the TLS handshake, which in
TDS precedes the login, so no credential reaches a server presenting another certificate (implemented with
go-mssqldb's `TLSConfig.VerifyPeerCertificate`). Without a pin the residual risk is a man in the middle on the
cluster network presenting its own certificate and receiving the credential; it needs control of the address the
entry names. The old tier's certificate is read with `openssl s_client` against the TDS port during onboarding
[unverified: SQL Server's TDS prelogin wraps TLS, so the thumbprint is best taken from the certificate file on the
old pods, `/var/opt/mssql/secrets` or the error log].

**Allowlist reload and production pins.** The file is re-read every 30 s and swapped in only when it is valid
(compared by SHA-256). A missing or invalid file disables the move controller's source access (condition
`SourceAllowlistInvalid` on every move, an event, metric `sqlop_move_source_allowlist_valid` = 0); the operator
keeps running. Every entry states `production: true|false`; a production entry needs `certificateSHA256` (and a pin
for every history host: each instance has its own certificate, and the listener's pin is never inherited), and one
address may carry only one pin. The loaded allowlist is an immutable snapshot swapped atomically; the pin travels inside
the resolved source target (address, pin, production flag) for the whole step, so nothing looks a pin up at connect
time, and a production target without a pin refuses to connect. SQL Server on Linux generates a new self-signed
certificate at each start unless one is configured (`network.tlscert` / `network.tlskey` in mssql.conf); the old tier
therefore needs a persistent certificate before a production entry can be pinned, or every restart of an old pod
breaks the pin (fails closed, but can stall a cutover). Entries without a pin are for CI (`production: false`).

**The operator's record.** `ConfigMap sqlop-move-<name>` (operator-owned, no secret) is created with the move before any
progress, carries the move's UID and an owner reference to it, and keeps the facts the safety rules depend on: the
pinned identity and, per cutover attempt, the recorded preferred primary and members, that REMOVE, the tail and RECOVER
were sent, the members a person declared lost, and the non-secret part of the allowlist entry held at the gate. Facts
are only added within an attempt; an attempt that touched nothing on the source is closed with a note ("attempt N ended
untouched") and the next window starts clean, with no manual step. A status that lost or changed a recorded fact makes
the move `Blocked StatusMismatch`; a missing record while the move has progress is `Blocked RecordMissing` (never
rebuilt from the status); a record of a deleted move of the same name is replaced only while the new move has no
progress (`RecordMismatch` otherwise). Nothing is unlocked by any of these, and a move with progress is never pinned
again. The record is a guard against accidents and status edits, not against a namespace admin: whoever may edit or
delete ConfigMaps in the move's namespace (namespace admins, cluster admins, the operator's own service account) can
still do harm, and that is who must be trusted with the namespace.

**Source identity (G3).** The first read pins `@@SERVERNAME`, msdb's `service_broker_guid` (unique per
installation), the database's family GUID and its availability group id, with the allowlist address
(`status.sourceIdentity`). Every later read is compared with it, before and during the cutover; the family check never
switches off. Every statement sent to the source carries a guard in the same batch (`GuardSQL`): `THROW` before the
statement unless the server name and broker GUID are the pinned ones, the database has the pinned family and is in
the expected state (ONLINE in the pinned group on its primary for REMOVE; ONLINE in no group for the tail and ADD;
RESTORING with this move's own tail device in msdb for the rollback's RESTORE statements). "In no group" is read as
"already removed" only if `cutover.removeSentAt` was recorded (locked write) before REMOVE.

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

**Login of long statements (round 2).** A RESTORE, BACKUP or RECOVER connection has no per-read cap (it would be
hours); its TCP connection gets an absolute deadline of 15 s for dial, TLS and login (a dialer of our own), and only
after the login is proven (`SELECT @@SPID`) is the deadline moved to the statement's bound. A frozen instance that
accepts the connection therefore ends a long statement after 15 s, not after its bound (regression test
`TestR2LongStatementLoginEndsAtTheLoginBound`). The tail's alarm is checked even while its statement is in flight.

**Long statements and read caps (G4).** Every connection has a per-read cap (go-mssqldb's `connection
timeout`, applied to every read including the login): the call's own bound plus 5 s, so a frozen instance that
accepts the connection and never answers ends the call (regression test `TestG4SilentSourceEndsAtTheReadCap`).
RESTORE and BACKUP statements run outside the reconcile (an in-process runner, one statement per member and move)
on their own connection whose cap is the statement's explicit bound. Each is bounded: 15 min plus the backup's size at a floor rate of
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
| Capture | metadata row counts on the source (`sys.dm_db_partition_stats`, no scan) | sessions still 0 |
| RemoveFromSourceGroup | gate (switch, instruction, window, marker) and zero sessions in this pass; `removeSentAt` recorded; source statement 1 (guarded) | the source reports the database in no group |
| TailLogBackup | sent back to back with REMOVE, in the same pass: gate, zero sessions, device recorded; source statement 2 (guarded), with the metadata row counts read in the same batch just before `BACKUP LOG` (the verification reference). If the tail is not taken within 5 minutes of REMOVE (an alarm checked also while the statement is in flight), or the window or instruction is gone, or it failed 3 times, the cutover STOPS (`Blocked SourceOutsideGroup`): nothing more is sent, nothing is added back; the condition gives the manual standby procedure (8.14) | the backup is in the source's msdb, the source copy is RESTORING; `outsideGroupSeconds` |
| ApplyTail | members restore up to and including the tail WITH NORECOVERY | every member at the tail's last LSN |
| Recover | every member read (an unreadable member means wait); no other copy writable; `recoverSentTo` recorded with a locked write; `RESTORE DATABASE ... WITH RECOVERY` on the member recorded at the start of the cutover only, never another (G1) | it is ONLINE; the others stay RESTORING |
| Group | creates the `SQLDatabaseGroup` (Adopt, seeding Manual, label `move`) or uses the referenced one | Healthy, Ready, Protected, every member joined and SYNCHRONIZED, client address set |
| FullText | probe or rebuild per catalog on the primary | statements succeed |
| Login | waits for `LoginsReady`, connects as the active tenant login (operator credential Secret) | `DB_NAME()` and `db_owner` |
| Verify | metadata row counts on the new primary vs those read on the source just before the tail (G6) | all equal; group still Protected |
| Publish | the group's EndpointSlice points at the primary | `stoppedAt`, `publishedAt`, `writeOutageSeconds` recorded; `TenantMayStart=True` |

A failed statement step is retried at most 3 times, then waits for the `retry` annotation. Before the
first source statement, withdrawing `cutover.requested` or the window ending aborts back to following.
`group.preferredPrimary` and `group.members` are recorded when the cutover starts and are immutable from then on
(CEL on the object and a controller check). At most one move that is not finalized exists per source database
(same allowlist entry, same address or same pinned instance), whatever its target; the older object wins.

**Verification mismatch (round 2).** The reference is the metadata row counts read in the tail's own batch, just
before `BACKUP LOG` (the source cannot be read again afterwards: it is RESTORING). When the operator could not
receive that read (restart in between), the fallback is the read in the same pass just before, and
`status.verification.reference` says which. On a mismatch the move stops (`VerificationFailed`) and lists the tables
and counts and a mismatch id; a person decides within 30 minutes: `spec.cutover.acceptVerificationMismatch {mismatchID, by, reason}` quoting that id (recorded in
status and an event) to go on, or a rollback.

**What the verification proves (G6).** Only metadata is read on the shared primary: row counts from
`sys.dm_db_partition_stats` (heap or clustered index, all partitions) of the 20 largest tables (or the listed ones),
read with the tenant stopped and zero sessions in the same pass as the tail-log backup, which needs exclusive
access. On the recovered copy the same counts are read. Together with the LSN check (every member at the tail's
last LSN before recovery) this proves that the copy is the source at the tail and that no table lost or gained rows
by count; it does not prove cell-level equality (an update that changes no count is not seen) and relies on the
metadata counts being exact, which they are for committed data on SQL Server 2005 and later
[unverified on our data: T-MIG compares exact counts on the new tier]. A full comparison would need a scan; when
wanted, it is done on the new tier only (COUNT_BIG on the recovered copy against a copy restored elsewhere), never
on the old primary.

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
| 1 | `ALTER AVAILABILITY GROUP [OMS_AG] REMOVE DATABASE [db];` | source primary, cutover | `allowSourceTailLogBackup` + window + marker | the database leaves OMS_AG; the primary copy stays ONLINE; the old secondary's copy stays RESTORING (unprotected from here) |
| 2 | `BACKUP LOG [db] TO URL/DISK = N'<prefix>/<db>_tail_<ts>_<n>.trn' WITH NORECOVERY, CHECKSUM, COMPRESSION;` | source primary, cutover | `allowSourceTailLogBackup` + window + marker | the source copy becomes RESTORING: nothing can write it; needs exclusive access, so it also fails while any session uses it |
| 3 | `RESTORE LOG [db] FROM URL/DISK = N'<new-tier log>' WITH NORECOVERY, CHECKSUM;` (repeated) | source primary, rollback after recovery | `rollback.allowSourceRecovery` | the source copy follows the new tier's log; stays RESTORING |
| 4 | `RESTORE DATABASE [db] WITH RECOVERY;` | source primary, rollback | `rollback.allowSourceRecovery` | the source copy is ONLINE and writable again |

Every statement in this table is sent with the identity guard in the same batch (above), and the cutover's
statements only while the gate holds at that moment (switch, instruction, window, marker).

**Automatically** (on the cutover instruction, inside the window, with every gate): statements 1 and 2 only, back to
back in one pass. **Only on a person's rollback instruction** (`rollback.requested` + `allowSourceRecovery`):
statements 3 and 4. Nothing else ever reaches the old tier: nothing is dropped, and the operator never sends
`ADD DATABASE` (after REMOVE the old secondary always holds a RESTORING copy, the old group's automatic seeding then
fails with "Database With Name Already Exists", and with REQUIRED >= 1 the old primary refuses commits until a
secondary rejoins; the fix is a DROP on the old secondary, which only a person may do). The way back ends with the
source ONLINE and writable on the old primary, outside its group, with no standby, and a person restores the standby
(8.14).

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
| after Remove, tail not taken within 5 min (alarm, also while the statement is in flight), window over, or 3 failures | ONLINE and writable, OUTSIDE OMS_AG, no standby | RESTORING | old tier, as it is; the tenant may be restarted there | `Blocked SourceOutsideGroup` with the time and the manual standby procedure; `retry` tries the tail again inside the window; rollback adds it back after its report |
| source answers with another identity | unchanged | unchanged | where it was | `SourceIdentityChanged`; no statement is sent |
| RECOVER sent, member unreadable | RESTORING | one possibly ONLINE | new tier at most (one copy) | `MemberUnreadable`; no other member is ever recovered |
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

10. Review gates of PR #25: source allowlist instead of a free address and credential (G7), pinned and guarded
    source identity (G3), recorded recovery target (G1), one move per source database and a rollback that
    recovers the source only after its own tail and with the new tier provably quiet (G2), per-read caps (G4),
    window and marker at every source statement (G5), metadata-only verification (G6).
11. Review round 2: no automatic re-add (the cutover stops in `SourceOutsideGroup`); REMOVE and the tail back to
    back in one pass; the login of a long statement bounded separately (15 s) from the statement; a dead member
    that was never sent RECOVER and never seen ONLINE does not stop the way back (replaced in round 3, below); a bad
    allowlist disables only the move's source access and is reloaded on change; an active cutover or rollback has
    precedence over any other move of that source; same source also by family GUID and group id (replaced in round
    3); the operator's record
    (`ConfigMap sqlop-move-<name>`) makes an edited status Blocked, never unlocked; production allowlist entries
    need a certificate pin; a verification mismatch needs a person's recorded decision.

12. Review round 3: the way back reads the current primary from the instances (not from `recoverSentTo` or a
    "seen ONLINE" flag); with a recorded RECOVER any unreadable member blocks unless a person declares it lost
    (`spec.rollback.lostMembers`); the pin travels in the resolved target and each history host has its own; an
    invalid allowlist is not an instruction to a started cutover (held entry; alarm from the REMOVE time); the record
    is per attempt, created with the move, UID-bound and owned by it; a verification acceptance must quote the
    observed mismatch id; the operator never sends `ADD DATABASE`; same source = group id + group_database_id or a
    shared address (the family GUID alone is shared by restored copies such as the -test replicas).

13. Review round 4: after a recorded RECOVER the way back no longer asks "is any copy writable?". The source is
    recovered only when every member is positively proven to hold nothing beyond what was shipped back (rule below),
    re-checked in the same pass immediately before `RESTORE ... WITH RECOVERY`; the "outside its group" alarm is a
    condition of its own (`SourceOutsideGroup`) raised from the recorded REMOVE time before anything else is read;
    the allowlist entry's fingerprint is recorded at the cutover gate, so a valid but changed entry after a restart is
    a person's stop.

14. Review round 5: a RESTORING copy outside any group is no longer proven by the position its instance reports;
    "no copy" is decided by name and by backup family and a vanished copy needs a person's confirmation; a statement
    for an unreadable member is honoured only after a minimum unreadable period and with its pod not running, and
    lapses when the member answers again; the position comparison with a writable copy says what is compared.

15. Review round 6: a new proven case, "never recovered", for the most likely real way back (the cutover's RECOVER
    failed before any group existed): proven only by the members' restore history matching, exactly, the
    restores the move recorded sending (table below).

16. Review round 7: "never recovered" is bound to the copy itself (its database_id, create_date and database_guid,
    read after the full restore and kept in the record; a copy dropped with its msdb history and restored again from
    the same backups has the same restore digest but another identity) and never applies with `group.create=false`;
    a REMOVE whose "done" record was lost in a restart is recorded done at the next observation of the database out
    of the group ("inferred after restart"); a hardened reading proves something only from a secondary the primary
    showed SYNCHRONIZED and not suspended at the reading, and not from a member the group's status listed as a
    former primary (where the group still existed when the way back started); "no pod" must hold at two
    observations at least 30 s apart.

**The way back's proof (rounds 4 to 7).** Once a RECOVER was recorded, each member is, as its own instance reports
it (`status.wayBackObservations`):

| Member state | What the way back does |
|---|---|
| no copy by name and no database of the source's backup family (`sys.database_recovery_status.family_guid`, or restored from the family per msdb), and this move never saw a copy there (`status.membersSeenWithCopy`, kept in the record) | proven |
| no copy by name or family, but this move saw a copy there before | blocks: SQL Server does not see a detached copy (`sp_detach_db`, or files left on disk); a person confirms the copy is gone by declaring it lost quoting its `stateID` |
| another database on the member has the source's backup family (a renamed copy), with or without a copy by name | blocks as a renamed copy; brought to a provable state or declared lost quoting its `stateID` |
| the member this rollback took the new-tier tail from WITH NORECOVERY, RESTORING at that tail | proven |
| RESTORING, in no group, and this move itself recorded its hardened position while it was a SECONDARY in the new group that the primary showed SYNCHRONIZED and not suspended, not listed as a former primary by the group's status, immediately before the move's own REMOVE on the primary; that REMOVE recorded done (or, after a restart between the REMOVE and its record, at the next observation of the database out of the group, marked inferred); reading and REMOVE in the operator's record; the reading and the position the instance reports now not beyond the position the source holds after shipping; that position includes the new-tier tail taken from the same primary after the REMOVE | proven [observed on real SQL Server once, see below] |
| "never recovered" (rounds 6, 7): a RECOVER was recorded, the move was to create the group itself (`group.create` true) and never recorded creating it; each copy is the one the move's full restore built (database_id, create_date and database_guid unchanged since recorded; never recorded = no proof); the RECOVER target's copy is RESTORING in no group and its msdb restore history since its chain started is exactly the restores this move sent and saw succeed (count and a digest of type, first and last LSN of each, kept in status and the operator's record), none WITH RECOVERY or without a backup set, no backup of the database taken there since, no availability group of the move's name on it; the member's own copy meets the same for its restores | proven: no copy was ever ONLINE, so none holds log the source does not have [the msdb question observed on real SQL Server, see below; the rule's own path not yet run there]. A deviation on a member (an unknown restore, a recovery, a group, a backup taken there, a history that cannot be read) puts that member back to the strict rule; a deviation on the RECOVER target puts every member back |
| RESTORING, in no group, without such a recording (taken out of its group by a person, `SET HADR OFF` or a REMOVE the move did not send; or position unknown or beyond) | blocks: readable and declarable, not proven; a person declares it lost quoting its `stateID` |
| ONLINE and PRIMARY, or ONLINE in no group (writable), exactly one such member | the tail is taken from it (`BACKUP LOG ... WITH NORECOVERY`), after checking that no other member reports a higher position; a member reporting higher blocks, and the condition says that the readings are of different kinds (the writable copy's position comes only from its own backups and restores, `redo_start_lsn` is NULL while ONLINE, so it under-reports) and what a person can check (`sys.dm_db_log_stats(...).log_end_lsn` on the writable copy against the others) |
| two or more writable | blocks: a person looks first |
| ONLINE as SECONDARY or RESOLVING, RESTORING in a group, RECOVERING, SUSPECT, any other state | blocks; the condition lists state, group, role and positions; a person makes the copy with the newest writes the only writable one (PRIMARY, or outside any group recovered with `RESTORE DATABASE ... WITH RECOVERY`) so the move takes its tail, or declares the copy lost quoting its `stateID`; the move sends none of these. `SET HADR OFF` makes a copy readable and declarable, not provable |
| cannot be read | blocks. A statement (no `stateID`) is honoured only when the member has been unreadable without a readable observation in between for `spec.rollback.lostMemberMinUnreadableSeconds` (default 300) AND the operator sees its pod is not running: no pod at two observations at least 30 s apart, or the member's StatefulSet scaled to 0, or the statement's required `podPreventedFromRestarting: true`. The member's StatefulSet starts a lost pod again by itself, so the condition tells the person to stop that first (`kubectl -n <ns> scale statefulset sqlop-<set>-<member> --replicas=0`; the instance-set controller does not scale it back, the volume is kept). The statement's time (`seenAt`), who, reason, what was seen of the pod, and the member's last readable observation (never overwritten by unreadable ones) are kept in `status.wayBackMembers` and written to the operator's record before the source's recovery is sent. If the member answers again before the source is recovered, the statement lapses (recorded; a lapsed statement never counts again, a changed one is needed) and the rules above apply |

A statement for a readable member must quote the `stateID` of the observation: it cannot be set in advance or reused
after the state changed, and it is never honoured for a writable copy. Its wording: the copy exists in state X at
position Y; declaring it lost gives up every write beyond the shipped position, and a person must make sure it is
never started as a primary again. Before round 4 a RESOLVING ex-primary counted as "not writable" and the source could
be recovered over its writes (reviewer probe `TestR24...`, kept as `TestR4WayBackRefusesAResolvingExPrimary`).

Why the position a RESTORING ex-secondary reports is not a proof (round 5): it is the highest of its restore history,
the backups taken on it and `MAX(sys.master_files.redo_start_lsn)`. The log a secondary hardened through the group
is in neither of the first two, and `redo_start_lsn` may be NULL or behind; such a copy can hold acknowledged writes
beyond what was shipped and still read "at or below". The move's own reading closes that only for copies its own
REMOVE took out of the group: a secondary cannot harden beyond its primary's log, and the primary's tail is taken
after that REMOVE and shipped; the reading is recorded so the proof does not rest on what the instance says
afterwards. A failover to the member and back in the seconds between the reading and the REMOVE is not excluded by
the reading itself; the REMOVE only succeeds on the replica that is primary then, and the tail taken from it covers
what the secondaries hardened.

**Observed on real SQL Server (SQLOP-18).** `TestSQLServerMove` ran for the first time in the
sql-integration part `move-disk` (SQL Server 2025 RTM-CU11 17.0.5065.9, EnterpriseDeveloper, three containers,
member c as the old tier, backups TO DISK; run [45258357259](https://github.com/squiderp/mssql-operator/actions/runs/45258357259), both cases PASS), and in the part
`move-s3` with every backup and restore `TO/FROM URL` under `s3://minio:9000/itest/move/` (a MinIO store in the job,
TLS with a throwaway CA; run [45260831502](https://github.com/squiderp/mssql-operator/actions/runs/45260831502), both cases PASS, 523/523 and 507/507 acknowledged rows
back on the old tier). Two runs, not a repetition study; the observations below were the same in both. What they
showed:

- T-MIG-6, "never recovered": msdb records **no row at all** for a `RESTORE DATABASE ... WITH RECOVERY` that reads
  no backup set. On the recovered target b, `msdb.dbo.restorehistory` since its chain started held exactly the five
  restores the move sent (full, differential, three logs: all `recovery = 0`, all with a backup set), the move's own
  count (5) and digest matched, and no backup had been taken there; the recovery itself left nothing. So the history
  check alone cannot tell a recovered copy from a never-recovered one: the rule rests on the copy being RESTORING
  (a recovered copy left ONLINE is not RESTORING) and, for a copy made RESTORING again, on the extra restore or the
  `BACKUP LOG ... WITH NORECOVERY` that needs (counted in "backups taken there"). The text above already said so
  for this outcome. The "never recovered" path of the way back itself (RECOVER failed before any group) was not
  exercised: the no-group case recovers the source by the after-the-tail path.
- T-MIG-5, proof by the move's own reading: the reading recorded for secondary a immediately before the move's
  REMOVE on b was `last_hardened_lsn` 45000000133600001, SECONDARY, primary view SYNCHRONIZED, not suspended. After
  the REMOVE, a reported RESTORING in no group, last restore 45000000112800001 (the old tier's tail), no backups,
  `redo_start_lsn` 45000000133600001 (equal to the recorded hardened LSN) and no hardened LSN (no longer in a
  group); the new-tier tail taken from b afterwards ended at 45000000140800001. So the removal on the new primary
  left the secondary copy RESTORING outside the group, its `redo_start_lsn` matched the recorded reading, and the
  reading was below the shipped tail: the proof held and the source was recovered with every acknowledged row
  (497 of 497).
- For about 20 s after that REMOVE (21 s in both runs) the way back read a as **ONLINE in no group** (position 45000000112800001,
  `redo_start_lsn` 45000000112800001) before it turned RESTORING. The move blocked (`NewTierNotQuiet`) for that time
  and went on by itself once a read RESTORING. A secondary's database reads ONLINE in `sys.databases` while it is in
  a group; until it has processed the removal it is not a writable copy, but it reads like one. Not tested: a
  member that stays in that state.
- `sys.database_recovery_status.family_guid` for a RESTORING copy: not read separately by this run (no renamed copy
  was present; "other copies" was empty on a). Still unverified.

Questions as they stood before the run (kept for the record):

[asked before SQLOP-18: "never recovered"] The questions T-MIG must answer, recorded by `TestSQLServerMove`
(in-group case, log line `OBSERVATION T-MIG-6`, read on the recovered target): does msdb record a
`RESTORE DATABASE ... WITH RECOVERY` that reads no backup set (a `restorehistory` row with `recovery = 1` and no
backup set, or no row at all), and what distinguishes a copy that was recovered and restored again (the extra
restore rows; a `BACKUP LOG ... WITH NORECOVERY` taken there). If the recovery leaves no row, a copy recovered and
made RESTORING again is still caught by the extra restore or the backup it needs; a copy recovered and left ONLINE
is not RESTORING and is not proven by this rule.

[asked before SQLOP-18: proof by the move's own reading] The question T-MIG must answer, recorded by
`TestSQLServerMove` (in-group case, log line `OBSERVATION T-MIG-5`): for a secondary of the new group, what
`sys.dm_hadr_database_replica_states.last_hardened_lsn` (own replica) reports immediately before `REMOVE DATABASE`
on the primary, and what `sys.master_files.redo_start_lsn`, the restore history (`msdb.dbo.restorehistory`) and
the backups taken there report for that copy after the REMOVE (and after `SET HADR OFF`), compared with the
new-tier tail. Also unverified: that the removal on the new primary leaves every secondary copy RESTORING outside the
group (Microsoft documentation; modelled so in the fake), and that `sys.database_recovery_status.family_guid` is set
for a RESTORING copy (if it is NULL, a renamed RESTORING copy is seen only through the msdb restore history).

**G8 checks, as observed in runs [45258357259](https://github.com/squiderp/mssql-operator/actions/runs/45258357259) (TO DISK) and [45260831502](https://github.com/squiderp/mssql-operator/actions/runs/45260831502) (TO URL, MinIO):** `last_log_backup_lsn` after
`RESTORE ... WITH RECOVERY` is enough for the group's `NoLogChain` check (the group created around the recovered
copy reached the cutover's Done 14 s after the Group step; `TestSQLServerMove` in-group case); a restored backup keeps
what lets the differential be chosen (pre-seed restored full, then the differential, then only the logs after it,
both cases); `REMOVE DATABASE` on an EXTERNAL group runs without session context (the in-group case removed
OMS_MoveT1 from OLDT_AG on the old-tier instance, member c, with the move's plain statement); restored copies join without
seeding (Manual seeding; secondary a was SYNCHRONIZED in the new group before the REMOVE). **Still unverified:**
that `percent_complete` moves during the redo phase (a long restore in the scale test T27; the watchdog cancels
after 15 minutes without progress); that `sys.dm_db_partition_stats` counts equal exact counts on our tenants
(T-MIG); the S3 path against OVH Object Storage itself (CI exercised `TO/FROM URL`, chain discovery from msdb under
an S3 prefix, the tail and the new-tier tail TO URL, all against MinIO; the dev rehearsal is the first run on OVH);
Standard edition (the group never reports Protected: the move test
skips it).

**Defects the first real run found (fixed in SQLOP-18).** The fake SQL client of the envtest tests never runs
`TDS`, so two defects in it stopped every move before its first restore: (1) free space was matched against
`sys.dm_os_volume_stats.volume_mount_point`, which SQL Server on Linux returns as NULL (CI image, and the dev
cluster's 17.0.5005.3 on its PVC, read-only check): no member ever started a restore (run 45251683867); free space is
now taken from the files in the default directories. (2) `TargetDatabase` read one row of its first result set and
then asked for the next set, which go-mssqldb reports only after the first set is read to its end (the same driver
behaviour as SQLOP-14 #10 in `internal/rg`): the restore history was never read and every member restored the full
backup again in a loop (run 45255015285).

Not built: continuous reverse shipping, an automatic rejoin of OMS_AG's old secondary, the platform
items of 9.9 (backup CronJobs for groups, exporter, alerts, chart values), and a metric for the stop.

## 8.14 Runbook: one tenant

Before the evening (days ahead):
1. A cluster admin adds the old tier to the operator's source allowlist (`--move-sources-file`, the ConfigMap
   in `sqlop-system`): name, listener host and port, the other old instances, the credential Secret and, when
   known, the certificate SHA-256; the operator is restarted to read it. The Secret is named in
   `config/sql-namespace-rbac/move-source-role.yaml` (applied). Check the instance set holds the backup
   credential for the prefix (`kubectl -n sqlop get sqlinstanceset production -o jsonpath='{.spec.backupCredential.url}'`).
2. Check no same-named database exists on the members (`SELECT name, state_desc FROM sys.databases`);
   drop stale copies by hand after a copy-only backup.
3. A cluster admin applies the move (sample `config/samples/sqlop_v1alpha1_sqldatabasemove.yaml`, `source.endpoint`
   = the allowlist entry) with `preSeed: true`. Check `status.sourceIdentity` names the expected server.
4. Watch `kubectl -n sqlop get sqlmove` until `ReadyForCutover`; `status.members[*]` shows lag, pending
   bytes and expected catch-up. A `ChainBroken` condition stops here: take a new full backup on the
   source and set the `reset-chain` annotation.

The stop:
5. Announce; suspend the tenant's refresh CronJobs; avoid the old log-backup minutes (:14-:16, ...).
6. Patch the move: `cutover.requested: true`, `windowStart`/`windowEnd` (the window must hold until the tail
   is taken: every source statement checks it), `requestedBy`, `allowSourceTailLogBackup: true`. The move goes
   `CuttingOver`, step `WaitTenantStopped`.
7. Scale every tenant workload to 0, pause its ECP channels; then set `cutover.tenantStopped: true`.
   If `TenantSessions` shows, find the sessions on the old primary and stop their clients. REMOVE is sent only
   with zero sessions; if sessions come back before the tail, the move adds the database back after 5 minutes
   and stops (`Cutover=False Aborted`): find them, then set a new window.
8. Watch the steps; `stoppedAt` is the tail-log backup. On `GroupNotReady`, `VerificationFailed` or
   `StepFailed`, decide within 30 minutes: fix and set the `retry` annotation, or roll back (step 11).
   `MemberUnreadable` after RECOVER means wait for the member: never recover another one by hand.
9. At `CutOver` (`TenantMayStart=True`), switch the tenant's values to `sql.secretName: oms-sql-login`,
   Argo sync, scale up; run the health and parity checks (8.5).
10. Record `status.cutover.writeOutageSeconds` and `outsideGroupSeconds` and the tenant's own stop in the wave log.

When the cutover stops in `SourceOutsideGroup` (the tail was not taken within 5 minutes of REMOVE):
- The source database is ONLINE and writable on the old primary but outside OMS_AG with no standby. The tenant may
  be restarted on the old tier as it is (old values).
- Either find what kept the sessions, then set the `retry` annotation to take the tail inside the window, or restore
  the standby by hand: on the old primary `ALTER AVAILABILITY GROUP [OMS_AG] ADD DATABASE [db];`. If automatic seeding
  then fails because the old secondary holds a copy ("Database With Name Already Exists"): on the old primary
  `ALTER AVAILABILITY GROUP [OMS_AG] REMOVE DATABASE [db];`; on the old SECONDARY check
  `SELECT state_desc FROM sys.databases WHERE name = N'<db>';` shows RESTORING and that this instance is not the
  primary (`SELECT role_desc FROM sys.dm_hadr_availability_replica_states WHERE is_local = 1`), then
  `DROP DATABASE [db];` there; then `ADD DATABASE` again on the old primary right after a log-backup slot (:00, :15,
  :30, :45 plus the job's run time) so that no log backup runs during seeding (error 1412). These are the steps that
  worked in the incident of 2026-10-12. Or roll back (step 12): the database stays outside its group without a
  standby, and the rollback reports the old group's REQUIRED value, its seeding modes and the old secondary's copy so
  the person knows what the rejoin will meet.
- If the allowlist file turns invalid or goes missing during the cutover, the move keeps the entry it held at the
  gate (in memory) and goes on. After an operator restart with an invalid file it cannot reach the source and shows
  `SourceOutsideGroup` with the time; a valid file that removed or changed the entry is a person's stop and shows the
  same. The "outside its group since" alarm runs from the recorded REMOVE time, also when the source cannot be read.

On `VerificationFailed`: the condition lists the tables and counts and publishes a mismatch id
(`status.verification.mismatchID`, from the differing counts and the time they were observed). Decide within 30
minutes (8.6): accept with `spec.cutover.acceptVerificationMismatch {mismatchID: <that id>, by, reason}`, or roll back.
An acceptance set before a mismatch was observed, or quoting another id, is refused (`VerificationDecision=False
AcceptanceRefused`) and never honoured later.

The way back (until finalize). Each step names what to check first; the old copy is never made writable while a
new-tier copy is writable.
11. Check: `status.cutover.recoverSentTo`. On EVERY member of `status.cutover.members` run
    `SELECT d.state_desc, d.group_database_id, ISNULL(ars.role_desc, N'') FROM sys.databases d LEFT JOIN
    sys.availability_databases_cluster adc ON adc.group_database_id = d.group_database_id LEFT JOIN
    sys.dm_hadr_availability_replica_states ars ON ars.group_id = adc.group_id AND ars.is_local = 1 WHERE d.name = N'<db>';`
    A copy is writable when `state_desc = ONLINE` and (`group_database_id` is NULL or the role is `PRIMARY`).
    - `recoverSentTo` empty: no member copy can be writable from this move; a member that cannot be queried does not
      matter.
    - `recoverSentTo` set: the new tier may hold newer data on ANY member (a failover may have moved the primary).
      The current primary is the member that reports a writable copy NOW, whatever `recoverSentTo` says. A member
      that cannot be queried counts as possibly holding the newest data. If no queried member reports itself
      PRIMARY, the newest data may be only on the unreadable one: the right action is a failover on the new tier, not
      a way back.
12. Scale the tenant to 0 and keep `cutover.tenantStopped: true`. Set `rollback.requested: true` and
    `rollback.allowSourceRecovery: true`.
    - `recoverSentTo` empty: the move restores the source WITH RECOVERY only after checking, in the same batch, that
      the source is RESTORING after this move's own tail-log backup (`status.cutover.tailURL` in the source's msdb).
    - `recoverSentTo` set: first set `confirm-delete` on the SQLDatabaseGroup and delete it. The move then takes the
      current primary's copy out of its group (recording the secondaries' hardened positions first), takes its tail
      WITH NORECOVERY, ships the new tier's log to the source, and recovers the source only after proving every member
      again (table in 8.13). A member that cannot be read stops it; the only way out is
      `spec.rollback.lostMembers: [{member, by, reason, podPreventedFromRestarting}]`, by which a person asserts that
      this member's copy is destroyed or will never be started again and that any write only it held is given up.
      Honoured only after the member has been unreadable for `rollback.lostMemberMinUnreadableSeconds` (default 5
      minutes) and with its pod not running: first `kubectl -n <ns> scale statefulset sqlop-<set>-<member>
      --replicas=0` (its StatefulSet restarts a lost pod by itself), or keep the pod from being scheduled and set
      `podPreventedFromRestarting: true`. Recorded in status, the record and an event; it lapses if the member
      answers again before the source is recovered. A readable copy the move cannot prove (for example one a person
      took out of its group with `SET HADR OFF`) is declared the same way, quoting its `stateID`.
    - By hand (move unavailable): the same order, never `RESTORE ... WITH RECOVERY` on the old copy while step 11
      shows a writable copy or a member that cannot be queried.
13. At `RolledBack` the source is ONLINE and writable on the old primary, OUTSIDE OMS_AG, with no standby: start
    the tenant with the old values, then restore the standby by hand with the procedure above
    (`status.rollback.oldGroupReport` says what the rejoin will meet). The move never adds it back.

After the rollback window:
14. Set `finalize: true`; `status.cleanup` lists the copies a person may drop (the RESTORING source copy
    and its old secondary, or after a rollback the members' copies and the empty availability group).
