# 17. Rehearsing the production SQL migration on dev (SQLOP-18)

Status: plan, owner decisions D1 and D2 taken. Date: 2026-11-23. Work item SQLOP-18, issue
[#39](https://github.com/dijarvrella/mssql-operator/issues/39). Built from the SQLOP-18 action plan (four read-only
reports on the migration path, the dev cluster, the dev kit and the production dependencies, and two reviews),
then changed by the owner's answers OQ-06, OQ-07 and OQ-08 of 2026-11-23 (section "Owner decisions").

**What changed since the first plan, in one paragraph.** The first plan asked for three new r3-32 nodes for the new
tier (D1 option A). The owner rejected new nodes and asked instead that the operator take the memory and CPU the
user defines as given (OQ-06 and OQ-08, quoted verbatim in "Owner decisions"). The new three-member tier therefore runs on the **three existing r3-16 SQL nodes of the dev
cluster, beside the old OMS_AG pair**, at a size the operator accepts after the sizing change below. The dev
infrastructure is not changed (the infra pull request for the three pools was closed unmerged). The owner also
approved the dev test data, the dev-only backups with a dev-only S3 key, the privileged network-cut pods and the kit
marker ConfigMap (D2).

**What touches production.** The rehearsal runs on the dev cluster `oms-dev-us-east-va` only. Three things in it
still reach production, and each needs its own owner go:
1. **Changes to the shared tenant chart `apps/charts/oms` on k8s main.** Argo CD syncs every production tenant app
   from `main` (prune and selfHeal on). A chart merge is a production change (D9).
2. **Edits under `platform/` in k8s.** The dev monitoring, alerts, state reporter, logging and the `sql-ag`
   NetworkPolicy are built from the same `platform/` files as production. Every dev change goes into a
   `clusters/dev/` overlay; a change that has to go into `platform/` is a production change and waits.
3. **CI on the Squiderp runners.** Those runners run on the production cluster's CI node pool. The real-SQL CI jobs
   use production-cluster nodes (allowed by the owner), one at a time, with the existing runner limits.

Nothing else here reads or writes the production cluster, its SQL Servers or its buckets.

## The goal

Today the customers run on the open-source operator (v0.46): one availability group, OMS_AG, with two copies
(`oms-ag-0`, `oms-ag-1`). The target is this operator with three SQL Servers, one availability group per customer
database with three copies, each server primary for about a third of the databases. The rehearsal does the whole
journey on dev, on dev data only, in the order production will use: the old tier stays untouched while databases move
off it in waves, a customer stays connected through its move, backups keep running on both tiers, the 2026-11-18
network loss is rehearsed at pod and at node level, each node fails over once, the real test customer is rolled back
and forward, a node is replaced, the ~85-group scale is measured and the old tier is retired. Every step is measured;
the production runbook is written from those measurements.

## Where it runs: three shared nodes (D1, decided)

| Node (r3-16: 2 vCPU / 16 GB) | Allocatable | Holds today | Free today | New-tier member |
|---|---|---|---|---|
| `sql-ag-r3-16-node-87af57` | 1840m / 13.45 GiB | DaemonSets, coredns, konnectivity | ~1380m / ~13.2 GiB | a |
| `sql-ag-r3-16-node-e835dd` | 1840m / 13.45 GiB | `oms-ag-0` (old secondary, 1 CPU / 6 GiB) | ~480m / ~7.1 GiB | b |
| `sql-ag-r3-16-node-49e2e3` | 1840m / 13.45 GiB | `oms-ag-1` (old primary, 1 CPU / 6 GiB) | ~480m / ~7.1 GiB | c |

All three carry the label and taint `workload=sql-ag` (`NoSchedule`). Members are pinned with
`nodeSelector: {kubernetes.io/hostname: <node>}` and tolerate `workload=sql-ag:NoSchedule`. No member label is put on
a node and no node is added.

**Size of each member: the old pair's defined spec.** Memory requests = limits = `6Gi`;
`memory.memoryLimitMB 4608`, `memory.maxServerMemoryMB 3584` (the same SQL memory limit as the old pair); CPU limit
`1` (as the old pair) with CPU request `400m` so the member schedules beside the old pod (the old pod already
requests 1 CPU of the node's 1840m). On `e835dd` and `49e2e3` that leaves about 80m CPU and 1.1 GiB of requests free;
on `87af57` about 980m and 7.2 GiB. No new or bigger nodes.

**Sizing contract (operator change, built in a sibling SQLOP-18 branch).** Main today accepts only Guaranteed
members with `limits.memory >= memoryLimitMB + 4096 MiB` and `maxServerMemoryMB <= memoryLimitMB - 8192`, so the
smallest member is 13 GiB and nothing fits beside the old pair. After the change:
- `spec.resources` and `spec.memory` stay the set-wide default. Each member may override them with
  `spec.members[].resources` (`corev1.ResourceRequirements`) and `spec.members[].memory` (`InstanceMemorySpec`). A
  member's effective size is its override, otherwise the set default.
- The operator takes what the user writes as given (owner rule, "Owner decisions" D1): it never rewrites the size
  fields (no mutating webhook, no defaulting code, no CRD default on them; the controller updates the set object
  only for its finalizer and otherwise patches status) and never asks for nodes. It refuses only what SQL Server
  cannot start with or what cannot be scheduled: `memoryLimitMB < 2048`; `maxServerMemoryMB < 1024`; a request
  above its limit. Nothing else is refused: a missing container memory limit, a container limit close to or below
  `memoryLimitMB`, and `maxServerMemoryMB > memoryLimitMB` (SQL Server caps it) are accepted and only reported. The
  set-wide default is checked even when every member overrides it.
- Today's fixed rules (13 GiB minimum, Guaranteed QoS / CPU requests = limits, 4096 MiB headroom, 8192 MiB below the
  SQL limit) are no longer rules: a member under them sets the informational condition `SizingBelowRecommended`
  (True, with a reason naming the member and the rule) and nothing else happens. Limits without requests count as
  Guaranteed (the API server defaults the requests to the limits).

The dev kit's variant for this cluster (`deploy/dev/oms-dev`) and the k8s manifest of the new tier use the planned
dev size. Main's operator and CRDs refuse that size until the sizing change is merged and deployed.

**What sharing the nodes changes, compared with the first plan.**
- **A node-level cut hits both tiers.** Cutting `e835dd` cuts new member b and the old secondary `oms-ag-0`; cutting
  `49e2e3` cuts member c and the old primary `oms-ag-1`, which can make the old operator fail over after 30 s
  (and a failover of OMS_AG voids every open move). The old-pair baseline (Phase 2) is therefore taken before the
  new tier exists, and new-tier node cuts aim first at `87af57` (member a, no old-tier pod). One extra cut on a
  shared node measures the effect on both tiers at once.
- **CPU contention.** On `e835dd` and `49e2e3` the member requests 400m and may burst to its limit of 1 CPU, the
  old replica holds 1 CPU, and the node has 2 vCPU (1840m allocatable). Together the two SQL Servers can ask for
  the whole node, so they compete for the same cores under load; the member is Burstable, not Guaranteed, and the
  old pod (requests = limits) keeps its CPU first.
- **Memory.** The member's 6Gi plus the old replica's 6Gi is 12 GiB of the node's 13.45 GiB allocatable: no room for
  a second member, a bigger member, or a third SQL pod on the two shared nodes. Under node memory pressure the
  Burstable member is evicted before the Guaranteed old pod.
- **Slower and noisier timings.** Seeding, redo, catch-up after a cut and the scale test are slower than on
  production's r3-256 nodes. Durations measured here are an upper bound and a comparison between runs, not a
  production estimate. Write-loss and correctness results are unaffected.
- **Node names, not member labels.** A node that OVH recreates (upgrade, repair, pool change) gets a new name,
  and the member's pod stays Pending until its nodeSelector is updated. This is a known limitation on dev;
  production uses one-node pools that carry member labels.
- **One tier of this operator at a time on these nodes.** The dev kit's own three-member tier needs the same room
  as the rehearsal's new tier. Run the kit tier (`install.sh --variant oms-dev`) or the new tier, never both.
- **No infra change and no new cost.** Phases 1 and 10 lose their Terraform steps (see below). Quota is unchanged.

## What we start from (verified 2026-11-23)

- **Dev old tier:** OMS_AG on `oms-ag-0` (node `e835dd`, secondary) and `oms-ag-1` (node `49e2e3`, primary since an
  automatic failover on 2026-11-19), 1 CPU / 6 GiB each, 80 GiB volumes, reclaimPolicy Delete (production: Retain).
  HADR settings match production (EXTERNAL, synchronous commit, REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT 0,
  session timeout 10). Old operator: automatic failover on, threshold 30 s. The headless Service is
  `oms-ag-headless` (there is no Service `oms-ag`). `mssql.conf` sets no `network.tlscert`, so SQL Server makes a new
  self-signed certificate at every start.
- **Data:** OMS_AG holds one database, OMS_UpstateProduceTest (~32 GB), used by `tenant-upstateproduce-test` through
  `oms-ag-listener`. Its worker writes all the time. No backups run on dev (no jobs; the log waits on LOG_BACKUP).
- **Tenant app under Argo:** the ApplicationSet generates the tenant Application with automated prune and selfHeal.
  A hand `kubectl scale` is undone in seconds; stop and start go through Git.
- **This operator** (an older main, 71301fb, at the time of writing) is installed in `sqlop-system`, idle, all
  safety flags off, no move allowlist, memory limit 128 MiB. This stack is based on main 5332d16.
- **The move code** runs against a real SQL Server in CI since main c66a480 and 49adaea: `sql-integration.yml` parts
  `move-disk` (`TO DISK`, run 45258357259) and `move-s3` (`TO URL` against MinIO, run 45260831502), both PASS (design
  08, 8.13). It has not yet run on a cluster; its `TO URL` path against the dev bucket first runs on dev.
- **Move identity pin:** a move pins the source `@@SERVERNAME`, msdb broker GUID and group id at its first read; any
  later failover of OMS_AG makes it refuse.
- **Groups default to REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1** (OMS_AG runs 0). A primary cut off from both
  peers refuses commits for the whole cut, and nothing fails over automatically.
- **Session timeout:** `spec.failover.sessionTimeoutSeconds` is applied to every replica of every group
  (`MODIFY REPLICA ... WITH (SESSION_TIMEOUT = n)`, reconciled) since main 780879a.
- **Not reconciled today:** `spec.serverLogins`, `spec.members[].drain` (the PDB is `maxUnavailable: 0`, so `kubectl drain` blocks); no backup
  jobs for groups; no automatic failover; planned moves behind `--allow-planned-moves`.
- **About 40 components assume one listener and one primary** (backups, restore checks, vault refresh, PreSync
  backup, exporters, alerts, the state reporter, network policies, ECP and cutover scripts).
- **Someone else also works on dev.** Every write phase starts with a coordination note.

## How the rehearsal maps to production

| | Production (described only) | Dev rehearsal |
|---|---|---|
| Old tier | OMS_AG, 2 x r3-256, 83 DBs + 13 standalone | OMS_AG on 2 of the 3 r3-16 SQL nodes, 1 real + 5 synthetic DBs, 1 standalone synthetic DB |
| New tier | 3 new r3-256 nodes beside the old pool, one-node pools with member labels | the same 3 r3-16 nodes, shared with the old pair, pinned by hostname, 400m-1 CPU / 6 GiB per member |
| Edition | Enterprise (`EnterpriseCore`) | `EnterpriseDeveloper`; the production manifest is checked by server-side dry run |
| SQL image | FTS image, same build as OMS_AG | the same FTS digest (17.0.5005.3, CU9) |
| Spread | from a re-measured placement | 2/2/2 from the same placement script and weights |
| Groups per instance | ~85 | 6 in the main rehearsal, ~85 tiny groups in the scale test |
| Backups | old CronJobs for OMS_AG, new per-member jobs | the same jobs, dev bucket, a dev-only key |
| Network loss | standby node lost its network 17 times, 18-50 s write stalls | pod-level and node-level cuts, 25-45 s; a node cut on a shared node hits both tiers |

## Measurements used in every phase

A step is done only when these are recorded and attached to SQLOP-18.

- **Customer stop (s):** from the Git commit that stops the tenant to the first successful app request that reads
  the database, by an external probe every second; also `status.cutover.writeOutageSeconds`, `outsideGroupSeconds`
  and the Argo sync durations.
- **Writes lost (must be 0):** a probe writer per database inserts a sequence number every 200 ms and logs every
  acknowledged number; acknowledged minus present must be 0 after each event.
- **Write stall and commit latency:** longest gap between acknowledged writes, p50/p99 commit latency per database,
  and `connected_state_desc` / `synchronization_state_desc` every 500 ms on both tiers.
- **Primaries per node:** per group, as an a/b/c count.
- **Backup chain:** point-in-time restore just after the hand-off into a scratch database (dropped after), with a
  row-count check.
- **This operator:** restarts, peak memory, reconcile errors, leader changes, and the `SizingBelowRecommended`
  condition.
- **Old operator (every move and failure event):** peak memory, restarts, logged actions (endpoint restart,
  failover, repair), and the OMS_AG write stall during REMOVE DATABASE and the tail backup.
- **Node pressure (new, because the nodes are shared):** CPU use and throttling of every SQL container on the
  node, per event, so a slow step can be told apart from contention.
- **Alerts:** count per event by severity and by the production routing rule (dev alerts do not page).

---

## Phase 0: groundwork in branches (no dev writes)

1. **Move CI (done on main):** `TestSQLServerMove` runs against a real SQL Server on the Squiderp runners as
   `sql-integration.yml` parts `move-disk` (c66a480) and `move-s3` (MinIO, `TO URL` and chain discovery over a
   prefix, 49adaea); what the first runs showed was fixed and is recorded in design 08, 8.13.
2. **Operator code:**
   - the sizing contract above, with tests for every refusal and for `SizingBelowRecommended`;
   - `spec.failover.sessionTimeoutSeconds` (`ALTER AVAILABILITY GROUP ... MODIFY REPLICA ... WITH (SESSION_TIMEOUT
     = n)`, reconciled): done on main (780879a, 5332d16);
   - the sample move allowlist `config/samples/move-sources.yaml`: `production: false` and history hosts on
     `oms-ag-{0,1}.oms-ag-headless.sql-ag.svc.cluster.local` (done in this branch, with a test that the operator's
     parser accepts it);
   - the dev kit (done in this branch, `docs/dev-cluster-testing.md`, "The kit on oms-dev-us-east-va"): the
     preflight accepts `oms-dev-us-east-va` by its kube-system UID (`test/devcluster/dev-clusters.sha256`) plus the
     owner's marker ConfigMap, beside the old operator's namespaces and CRDs, with the production deny list kept;
     `install.sh` installs only missing CRDs and uses the existing `sqlop-system` operator instead of installing a
     second one; network-cut tools `netcut-member.sh` (one SQL pod, port 5022 or all ports) and `netcut-node.sh`
     (a node from the other SQL nodes) whose rules expire in the kernel at the end time; the `oms-dev` variant at
     the planned dev size on the three nodes.
3. **Planned moves:** re-run T01 (planned move under load, outage <= 15 s) at current main; fix what fails. The
   flag stays off on dev until T01 passes.
4. **Tools** (not applied): probe writer, DB-reading HTTP stop probe, primaries-per-node query, backup-chain/PITR
   check, 500 ms HADR sampler, old-operator watcher, node-pressure sampler, stray-session finder.
5. **Synthetic data scripts:** dev-only databases `OMS_DevSynthA`, `OMS_DevSynthB` (high write), `ECPuller_K8s_Dev`
   (ECP-shaped), `OMS_DevSmall1`, `OMS_DevSmall2` (1-5 GB each), `OMS_DevStandalone` (in no group), six full-text
   catalogs on one of them; a generator of ~85 tiny groups for the scale test. Generated rows only.
6. **k8s dev-tier branch** (worktree from `origin/main`), `clusters/dev/` overlays only:
   - old-tier backups in `clusters/dev/sql/sql-ag/` from the production CronJobs, patched with kustomize `test` ops
     on every bucket, prefix and Secret field, on the dev bucket, retention dry run first; the Secret is made in the
     cluster from a dev-only key scoped to the dev bucket, never from a production key;
   - a dev-only NetworkPolicy in `sql-ag` allowing the `sqlop-system` operator pods to `app=oms-ag` on 1433;
   - the `sqlop-system` operator: the CI-green digest (with the sizing contract), `--move-sources-file`, the
     allowlist ConfigMap, the source credential Secret (made in the cluster from the dev sa), the move-source Role,
     256 MiB;
   - the new tier `clusters/dev/sql/sqlop/`: namespace `sqlop`; SQLInstanceSet with members a/b/c pinned by
     `kubernetes.io/hostname` to `87af57`/`e835dd`/`49e2e3`, toleration `workload=sql-ag:NoSchedule`, the planned
     dev size, FTS image by digest, `ghcr-pull-secret`, EnterpriseDeveloper, session timeout 10, 120 GiB
     `csi-cinder-high-speed-gen2`, `backupCredential` on the dev bucket, `network.clients` (tenant, one probe
     namespace per synthetic group, exporters, fleet-ops, devaccess, the new-tier backup job), `backupEgress` to S3;
   - a dev stopgap Job for the `prometheus` and `fleetops` logins with fixed SIDs on all three members;
   - onboarding RBAC per group (`config/tenant-rbac`, `config/sql-namespace-rbac` listing `sqlop-login-<group>`);
   - new-tier backups: a per-member CronJob that backs up only databases where
     `sys.fn_hadr_is_primary_replica(name) = 1`, to a prefix outside `_sqlbackup/`
     (`sqlop/<set>/<db>/full_|diff_|log_<ts>.bak`) so the old retention job never lists it; every move sets
     `rollback.newTierBackupURLPrefix` to it;
   - per-member exporter targets and alerts on the app node; logging for the new members.
7. **k8s chart branch** (production change, D9), all new behaviour off by default: `sql.secretName`
   (`oms-sql-login` replaces the env Secret everywhere), the migrate hook and the PreSync backup with the tenant
   login, `networkPolicy.sqlNamespaces` as a list, a render guard against `refresh.enabled` with
   `sql.secretName`. Acceptance: every tenant renders byte-identical at the old and new chart.
8. **"Am I primary" checks:** list every `is_local=1 | head -1` and draft per-database replacements, each marked dev
   overlay or `platform/` change.
9. **Production dependency tracker:** one WorkLedger item and GitHub issue per component group.

The first plan's infra step (three one-node r3-32 pools) is dropped (D1).

**Acceptance.** Move CI green (DISK and MinIO); sizing contract and session timeout merged with green tests; T01
result recorded; kit and netcut scripts pass their offline tests and a dry run against kind; all PRs open and
reviewed. **Writes to dev:** no.

## Phase 1: room for the new tier (D1)

No Terraform. Steps: coordination note; read-only check that the three nodes are Ready, carry `workload=sql-ag`, and
have the free requests listed above (at least 400m CPU and 6 GiB on each, after any change since 2026-11-23); check
that the descheduler policy and node-memory-guard leave SQL pods on these nodes alone; record the names of the three
nodes in the new-tier manifest. **Acceptance:** free room recorded per node; no `sql-ag` pod moved; oms-ag restart
counts unchanged. **Writes to dev:** none. **Production equivalent:** three one-node r3-256 pools with member labels
(production infra, its own go).

## Phase 2: make the old tier look like production, and the "before" numbers

Run before the new tier exists, so a node cut touches only the old pair.

1. Apply the dev old-tier backup CronJobs. With the dev-only key, show that a list of the production backup bucket
   is refused (nothing is read or written there). First retention run as a dry run; read its plan, then turn it on.
2. Create the five synthetic databases on `oms-ag-1` in FULL recovery, take a non-copy-only full of each (and of
   OMS_UpstateProduceTest) to the dev prefix, then add them to OMS_AG with automatic seeding. Create
   `OMS_DevStandalone` outside the group with its own full and log chain (~45 GB on 80 GiB volumes).
3. Probe writers through `oms-ag-listener` on every database.
4. Measure load per database for 30-60 minutes and place 2/2/2 with production weights (the two heavy writers and
   the ECP-shaped database on three different members).
5. **Baseline the 2026-11-18 incident on the old pair**, probes and the 500 ms sampler running:
   - pod-level cut of `oms-ag-0` (standby) with `netcut-member.sh --target sql-ag/oms-ag-0`, port 5022 then all
     ports, 25/35/45 s, three times each;
   - node-level cut of `e835dd` with `netcut-node.sh --node sql-ag-r3-16-node-e835dd`, 25/35/45 s, once each;
   - record write stall, commit latency, errors, `connected_state`, whether the old operator fails over or restarts
     endpoints, node NotReady and any Cinder attachment trouble.
   Goal: explain why production stalled 18-50 s with session timeout 10.
6. Point-in-time restore of one database from the dev bucket into a scratch database, then drop it.

**Acceptance.** OMS_AG 6 databases SYNCHRONIZED; standalone DB backed up; log backups every 15 min with no gap for
24 h; production bucket refused; PITR row counts match; baseline table per cut; placement recorded.
**Writes to dev:** yes (approved, D2).

## Phase 3: stand up the new tier beside the old pair

1. Upgrade the `sqlop-system` operator and the CRDs to the CI-green digest that carries the sizing contract
   (record the run). Apply the allowlist, source Secret, Role, 256 MiB, and the `sqlop-system` -> `sql-ag` 1433
   policy. Check `sqlop_move_source_allowlist_valid` = 1.
2. Apply `clusters/dev/sql/sqlop/`. Wait for Ready with one member per pinned node. Expect
   `SizingBelowRecommended=True` (the planned size is below today's recommendations) and record its reasons.
3. Run the server-logins Job; check sa, the dev S3 credential, `prometheus` and `fleetops` with equal SIDs, MAXDOP
   and cost threshold as on the old tier.
4. NP01 for this tier: tenant and probe namespaces reach 1433; an outsider is refused on 1433 and 5022; members reach
   nothing outside except S3.
5. Monitoring and logs for the new members (dev overlays). Nothing fires with no groups.
6. Server-side dry run of the draft production SQLInstanceSet (Enterprise, production sizes). Not applied.
7. Check the old pair: same primary, same probe stalls, no CPU throttling of `oms-ag-*` caused by the members.

**Acceptance.** Set Ready on the three nodes; NP01 pass; logins checked; member logs visible; operator memory peak
and restarts (expect 0); old tier unchanged; production manifest dry run accepted.

## Phase 4: pilot moves of synthetic databases, rollbacks, old-tier failures mid-move

The first `TO URL` run of the move on a cluster. No customer involved.

1. Move `OMS_DevSmall1` (`preSeed: true`, the dev prefix, `group.preferredPrimary` from placement, `login.secret`
   into its probe namespace, `rollback.newTierBackupURLPrefix`). Record pre-seed time and per-member lag until
   `ReadyForCutover`. Avoid the old log-job minutes.
2. Cut over (stop probe, `cutover.requested` with `allowSourceTailLogBackup`, then `tenantStopped`), restart the
   probe on the group Service. Check: writes lost 0, recovered on the preferred member only, 3 copies SYNCHRONIZED,
   OMS_AG no longer lists it, old copy RESTORING.
3. **Rollback B** (after recovery): new-tier log backup, delete the group with confirm-delete, `rollback.requested` +
   `allowSourceRecovery`; writes lost 0, ONLINE on the old primary; login SID check and remap on the old primary.
4. Clean up (finalize, drop member copies from `status.cleanup`, re-add to OMS_AG, fresh full) and move it again.
5. **Rollback A** on `OMS_DevSmall2` (before RECOVER).
6. Move `OMS_DevStandalone` (no-group path).
7. Delete the operator leader during pre-seed and between Capture and Recover: no duplicate statement.
8. **Old tier fails during a move** (moves of `OMS_DevSynthA` open): planned failover of OMS_AG during pre-seed and
   during follow; restart one old pod after the identity pin; record what each open move does and time the recovery
   (delete the move, drop member copies, fresh full if needed, new move).

**Acceptance.** 4+ completed moves including the standalone, 2 rollbacks, the old-tier failure cases with a written
recovery, writes lost 0, never two writable copies, operator survives the leader kill.

## Phase 5: move the real test customer with the app connected

1. Merge the chart branch (after D9 and the byte-identical render); the dev tenant render is unchanged.
2. Turn on `presyncBackup` for the dev tenant and run one release on the old path.
3. Create the move for `OMS_UpstateProduceTest` (login into `tenant-upstateproduce-test`, the existing user
   remapped). Keep pre-seed short (a few hours before the window).
4. Open a stray idle session in the database; time finding and clearing it.
5. Cutover through Git: commit A (every component to 0 replicas, CronJobs suspended), `cutover.requested`, zero
   sessions, `tenantStopped`; on `TenantMayStart` commit B (`sql.secretName: oms-sql-login`, `sqlNamespaces`,
   replicas back). Record each commit-to-synced time.
6. Checks: no tenant session on `oms-ag-*`; app health; CONTAINS probe on all 6 catalogs; the tenant cannot log in as
   sa; write load through the app, writes lost 0.
7. Backup hand-off: the old job stops backing it up; the new per-member job takes a FULL, then logs every 15 min;
   PITR to 30 min after the cutover; the old retention job leaves the new prefix alone.
8. Migrate hook with real pending patches under the tenant login.
9. Refresh guard: a branch with `refresh.enabled` fails to render.

**Owner decision:** D6, D7, D9.

## Phase 6: roll the real customer back, then forward again

After at least a day of app writes on the new tier, roll back with the app in the production order (commit A,
new-tier log backup, rollback, login remap, revert commit, re-add to OMS_AG with seeding), clean up, and move it
forward again. **Acceptance:** end-to-end rollback time, writes lost 0, app healthy on both tiers in turn; the
production rollback window per wave and a stop rule for the waves are written from it.

## Phase 7: remaining waves, mixed state, the scale test

1. Wave 1: `ECPuller_K8s_Dev` and `OMS_DevSynthA`; wave 2: `OMS_DevSynthB` and `OMS_DevSmall2`; 24 h in the mixed
   state between waves (both tiers' backups, exporters, state reporter, no duplicated alerts).
2. **Scale test, scaled down:** ~80 tiny synthetic groups so each member holds ~85 groups x 3 copies. Measure
   operator memory and restarts, `max_workers_count` against active workers, `work_queue_count`, the
   `sys.dm_hadr_*` sweep time, exporter series and alert-rule cardinality; then one pod-level cut, one node-level cut
   and one member pod kill at that count. With 3.5 GB of SQL memory and at most 1.5 CPU per member, and two members
   sharing their node with an old replica, this measures counts, threads and the operator, not throughput. Size the
   operator memory limit from the peak; drop the tiny groups.

**Acceptance.** OMS_AG holds 0 databases; primaries 2/2/2; writes lost 0 in every move; new-tier backups cover all
six databases and the standalone; scale table recorded. ECP is not rehearsed on dev (production gate).

## Phase 8: failures on the new tier (the 2026-11-18 rehearsal)

Flags: `--allow-automatic-resync=false`, `--allow-automatic-rejoin=false`.

1. **Pod-level cut of member a** (`netcut-member.sh --target sqlop/<member a pod>`), 5022 then all ports,
   25/35/45 s, repeated 6 times 3 hours apart. Member a is chosen because its node holds no old-tier pod.
2. **Node-level cut of member a's node** (`netcut-node.sh --node sql-ag-r3-16-node-87af57`), 25/35/45 s; record node
   NotReady, eviction timers, Cinder attachments and the member pod.
3. **One node-level cut of a shared node** (`e835dd`, member b and `oms-ag-0`), 35 s, to record what both tiers do
   at once. If OMS_AG still holds databases, it is recorded as an old-tier event too.
4. Judge each event by its own rule: groups whose primary is not on the cut member: no write errors, stall at most
   the session timeout; groups whose primary is on it (REQUIRED 1): expected stop = cut length + resync, threshold
   from D3.
5. Session timeout 5 and 15 on a repeat of step 1; keep the best.
6. Primary loss: force-delete the member pod with the most primaries; a person runs the printed FORCE_FAILOVER and
   the per-group SET ROLE / RESUME steps; measure per group and in total (paging-runbook input).
7. Manual FORCE_FAILOVER during a cut, then the cut ends: record what the operator reports (TwoPrimaries) and the
   steps to bring the old primary back as a secondary.
8. The operator under pressure: one step-1 event at a tight operator memory limit, and a leader kill during
   recovery.

**Acceptance.** Per event: write stall per database, errors, writes lost (0), time to SYNCHRONIZED, alerts, node
pressure. The Phase 2 old-pair baseline sits beside it. **Owner decision:** D3 (threshold); D2 approved.

## Phase 9: planned moves, node maintenance and node replacement

1. Once T01 passes in CI and D4 says yes: `--allow-planned-moves=true` and `spec.failover.plannedMoves: true`.
2. For each member: move its primaries away with `move-primary-to`, cordon its node, restart the member pod (the
   PDB blocks `kubectl drain`), wait for SYNCHRONIZED, uncordon, move the primaries back. On `e835dd` and `49e2e3`
   the cordon also keeps the old replica from rescheduling there; check that no old pod is evicted.
3. **Node replacement (changed by D1):** the nodes belong to the shared r3-16 pool, so a replacement also replaces
   a node of the old tier while it exists. Do it only after OMS_AG is empty (Phase 7), on member a's node
   (`87af57`): empty it of primaries, have OVH replace the node, record whether MKS waits for the PDB, how long the
   member pod stays Pending until its `kubernetes.io/hostname` nodeSelector is set to the new node name, whether
   the Cinder volume reattaches, and the time to SYNCHRONIZED.
4. After each failover, put the spread back to 2/2/2.

**Acceptance.** Per planned move: outage <= 15 s, writes lost 0; spread back to 2/2/2 after every event; node
replacement recorded end to end. **Owner decision:** D4.

## Phase 10: retire OMS_AG and the old operator on dev (design 8.9 order)

1. Leave OMS_AG empty for 7 days.
2. Move or retire the standalone databases; final full backups of master/msdb.
3. Stop the old-tier backup CronJobs; point or retire everything that named `oms-ag-*` or the listener.
4. Drop the RESTORING copies and old secondary copies from each finalized move's `status.cleanup`.
5. Patch the old PVs to Retain first; scale the old operator to 0; `DROP AVAILABILITY GROUP [OMS_AG]`; patch the CR's
   finalizers to `[]`; delete it with `--cascade=orphan`; scale the StatefulSet to 0; keep the PVCs. Then remove the
   listener, the `sql-on-k8s-operator-system` namespace and the old CRDs.

The first plan's step "remove the r3-16 SQL pool" is dropped: the new tier lives on that pool (D1b no longer
applies). Once the old replicas are gone, `e835dd` and `49e2e3` have ~1.6 CPU and ~13.5 GiB free each, and the
members may be resized through their per-member overrides.

**Acceptance.** Nothing on dev names `oms-ag`, `OMS_AG` or the old CRDs; the old PVs still exist; new tier and
tenant healthy for 24 h.

## Phase 11: production runbook and go/no-go

Write the production runbook from the measured dev steps (per-tenant cutover, waves and stop rule, rollback per
tenant and for the tier, failure procedures, old-tier failover during a move, node maintenance and replacement,
standalone databases, retirement). Go-live gates, each with dev evidence: move CI green; T01 and planned moves
passing; every phase's acceptance; the scale test and the operator memory size; D3 decided and its threshold met;
server logins reconciled by the operator (SQLOP-7) or a reviewed Job; new-tier backup jobs and per-member alerts;
every `is_local | head -1` check replaced; the chart's refresh guard, PreSync backup and migrate hook on the new
tier; D5 decided; an ECP cutover dry run; a plan for the 13 standalone / `*_next` databases; drain implemented if
Phase 9 needs it. Production members are sized at or above the recommendations, so `SizingBelowRecommended` must be
False on every production member.

## Owner decisions

**D1. Room for the new tier on dev. Decided 2026-11-23 (OQ-06, OQ-08).** OQ-06 asked whether to add three dev
nodes because the operator refused a SQL copy under 13 GiB. Answer (20:05Z), verbatim: "sounds stupid that operator
doesn’t allow you to set your own spec of memory per node etc." OQ-08 asked the owner to confirm a reading of that
answer. Answer (21:14Z), verbatim: "no but if I define a cluster just because operator manages it shouldn’t try to
overwrite those values and bring new nodes etc. to make it match. it should honor the predefined cpu/memory specs".
OQ-08 did not confirm the reading as written; the rule taken from it: the CPU/memory the user defines are taken as
given; the operator never rewrites them, never refuses them with its own sizing rules and never asks for new or
bigger nodes; it refuses only a value SQL Server itself cannot start with or a spec that cannot be scheduled (a
request above its limit); the old fixed rules (13 GiB minimum, 8 GiB gap, CPU requests = limits) are at most an
informational status line, never an action. No new dev nodes: the new tier runs at the old pair's defined spec on
the three existing r3-16 SQL nodes beside the old pair. The infra pull request for three r3-32 pools was closed
unmerged. Consequences: section "Where it runs".

**D2. Dev test data, backups and fault pods. Decided 2026-11-23 (OQ-07): yes, all three** — the synthetic and
standalone databases in dev OMS_AG's instances; dev-only backup jobs with a dev-only S3 key scoped to the dev bucket;
privileged pod-level and node-level cut pods; the kit marker ConfigMap `kube-public/sqlop-devkit-allowed` and the
dev-UID preflight. The dev writes themselves are a later step, run after the coordinator has checked the drafts.

**D3. Commit rule and failover on the new tier (production gate).** With REQUIRED 1 and no automatic failover, a node
that loses its network stops the groups whose primary is on it for the whole cut, then until a person acts. Options:
(a) build automatic failover and keep REQUIRED 1; (b) REQUIRED 0 like OMS_AG plus manual failover and paging;
(c) both. Recommended (a), with the Phase 8 threshold set by the owner.

**D4. Planned moves and node maintenance tests on dev.** Recommended yes once T01 passes. Blocks Phase 9.

**D5. Old-tier TLS for production moves (production only).** The old tier has no persistent certificate.
Recommended: `production: false` on an allowlist only cluster admins can write, with the in-cluster risk written
down. Dev uses `production: false`.

**D6. Tenant login, migrate hook and PreSync backup on the new tier.** Recommended: the tenant's own login for all
three. Blocks Phase 5.

**D7. Personal and tool logins on the new tier.** Recommended: dev `prometheus` and `fleetops` only; production a
named list agreed before wave 1.

**D8. Production waves, placement and stop rule.** Recommended: re-measured placement, small idle tenants first,
5-10 per wave, heavy tenants and each ECP database in its own window, the Phase 6 stop rule.

**D9. Merge the chart change to k8s main.** Recommended only with every new behaviour off by default and the
all-tenant render byte-identical.

## Risks

- Shared nodes: a node-level cut, a node replacement or a node failure hits both tiers; CPU contention between a
  member and an old replica on two of the three nodes; timings are slower than production's.
- A node-level cut may not hold for its whole length: Calico Felix (Canal on oms-dev, `FELIX_IPTABLESREFRESHINTERVAL=60`)
  moves its own jumps back above the cut's, and its chains ACCEPT allowed traffic. The helper re-pins its jumps
  every 5 s, prints packet counters at the start, middle and end, and probes the peer nodes' kubelet port during the
  cut; a probe that connects fails the cut (`CUT NOT EFFECTIVE`). Read those lines for every cut before using its
  timings; up to about 5 s after a Felix refresh may leak. Not yet observed on oms-dev.
- With the kit using the `sqlop-system` operator, T08 and T13 would kill or fence the operator that also manages the
  new tier: they are SKIPPED unless `--allow-shared-operator-faults` is given.
- Members pinned by node name: a node recreated by OVH leaves its member Pending until the manifest is updated.
- The planned member size is below today's recommendations (Burstable, small headroom): a SQL Server memory or CPU
  limit hit during the scale test is a dev artefact, recorded as such.
- The move's first `TO URL` runs on dev; CI covers DISK and MinIO, not OVH S3.
- Any OMS_AG failover voids every open move (identity pin); a cut of `49e2e3` can cause one.
- REQUIRED 1 without automatic failover turns a node network loss into a full stop for the groups whose primary is
  on that node (D3).
- A chart or `platform/` merge reaches production through Argo; only defaults-off changes with identical renders.
- A dev job with a wrong key could touch production backups; the dev-only key and the `test` ops guard it.
- About 40 components assume one listener and primary; one missed `head -1` check silently skips backups.
- ~85 groups per instance is beyond Microsoft's tested count; the scale test measures it first.
- The new tier must stay on the CU9 FTS build, or log restores back to the old tier may fail.
- Someone else works on dev; writes are coordinated.

## Unknowns

- Whether T01 passes at current main; whether the move's checks pass on real SQL.
- Real customer stop and SQL outage per move.
- Why production stalled 18-50 s with session timeout 10 (Phase 2).
- How much the shared CPU changes stall and resync times (Phase 3 step 7, Phase 8 step 3).
- Whether MKS node replacement respects the PDB; how fast Cinder reattaches.
- Behaviour at ~85 groups per member on small members.
- Whether every migrate-hook patch works as db_owner without sa.
- ECP cutover behaviour (not rehearsed on dev).
