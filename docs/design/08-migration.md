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
