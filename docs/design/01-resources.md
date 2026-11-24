# 1. Resources

## 1.1 API group, kinds, namespaces, names

| Item | Value | Why |
|---|---|---|
| API group / version | `sqlop.digitaldisruptors.tech/v1alpha1` | Disjoint from v0.46 `sql.mssql.microsoft.com` (`api/v1alpha1/groupversion_info.go:30`). The two operators can never watch each other's objects. |
| Kinds | `SQLInstanceSet` (short `sqlis`), `SQLDatabaseGroup` (`sqldg`), `SQLDatabaseMove` (`sqldm`, SQLOP-9) | One set of instances, many groups on it, one move object per tenant migration. |
| Operator namespace | `sqlop-system` | v0.46 runs in `sql-on-k8s-operator-system`. |
| SQL tier namespace | `sqlop` | v0.46 objects live in `sql-ag`. |
| Label / annotation / finalizer prefix | `sqlop.digitaldisruptors.tech/` | v0.46 uses `sql.mssql.microsoft.com/ag-role` (`internal/controller/sqlserveravailabilitygroup_controller.go:82`). |
| Leader election Lease | `mssql-operator.sqlop.digitaldisruptors.tech` in `sqlop-system` | v0.46 uses `0b2d3a99.mssql.microsoft.com` (`cmd/main.go:167`). |
| StatefulSets | `sqlop-<set>-<member>`, e.g. `sqlop-tier1-a`, one replica each | One StatefulSet per member, so each can be pinned, upgraded and replaced on its own. |
| Pods / SQL server names | `sqlop-tier1-a-0`, `-b-0`, `-c-0` (hostname = `@@SERVERNAME` = replica name) | |
| Headless Service | `sqlop-tier1-hadr` (ports 1433, 5022), `publishNotReadyAddresses: true` | Endpoint URLs `TCP://sqlop-tier1-a-0.sqlop-tier1-hadr.sqlop.svc.cluster.local:5022`. |
| Client Service per database | `sql-<group name>`, e.g. `sql-oms-skoolkraft`, no selector | See [02-addressing.md](02-addressing.md). |
| Availability group name | `AG_` + database name with every character outside `[A-Za-z0-9_]` replaced by `_`; if two names collide, append `_` + first 6 hex of SHA-256 of the database name | `OMS_Shell-Headquarters` -> `AG_OMS_Shell_Headquarters`. v0.46 rejects `-` in identifiers (`internal/sqlutil/agscripts.go:44`). |
| Group object name | DNS-1123 form of the database name, e.g. `oms-shell-headquarters` | |

Owner references: none from `SQLInstanceSet` to StatefulSets, PVCs or Services, and none from
`SQLDatabaseGroup` to its client Service or EndpointSlice. Deleting a custom resource (or its CRD) must
never garbage-collect a running SQL pod or a client address. v0.46 sets controller references on its
StatefulSet (`sqlserveravailabilitygroup_controller.go:334`), so deleting its CR deletes the pods; we do not
repeat that. Child objects carry the label `sqlop.digitaldisruptors.tech/instance-set=<name>` or
`sqlop.digitaldisruptors.tech/group=<name>` and are cleaned up by finalizers that require explicit confirmation
(section 4.6).

## 1.2 SQLInstanceSet

One per SQL tier. It owns: three StatefulSets (one pod each), PVCs via volume claim templates, the
headless Service, the mssql.conf ConfigMap, the HADR endpoint and certificates on each instance,
instance-level configuration (sp_configure, trace flags, server logins, BACKUP TO URL credential), the
NetworkPolicies ([12-network-isolation.md](12-network-isolation.md)), the PodDisruptionBudget, and the
staged rollout.

```yaml
apiVersion: sqlop.digitaldisruptors.tech/v1alpha1
kind: SQLInstanceSet
metadata:
  name: tier1
  namespace: sqlop
spec:
  edition: EnterpriseCore          # default and production mode (owner 2026-11-17).
                                   # Also: EnterpriseDeveloper (tests), Standard / StandardDeveloper (secondary mode)
  productKeySecretRef: null        # optional {name, key}; MSSQL_PID takes the key when set
  acceptEula: true
  image: ghcr.io/squiderp/mssql-server-fts@sha256:c154470bef1d5cda091ac0eccb37cc50494a17e65d8d0127369f18ce42d6d9cb
  imagePullSecrets:
  - name: ghcr-pull-secret
  saPasswordSecretRef: {name: sqlop-tier1-sa, key: password}   # operator use only
  members:                         # 3 in this design; 2..16 with scale-out (18-scale-out.md); names are permanent
  - name: a
    nodeSelector: {sqlop.digitaldisruptors.tech/member: a}
  - name: b
    nodeSelector: {sqlop.digitaldisruptors.tech/member: b}
  - name: c
    nodeSelector: {sqlop.digitaldisruptors.tech/member: c}
    # optional per-member size (SQLOP-18): each block replaces the set default for this member only
    # resources: {requests: {...}, limits: {...}}
    # memory: {memoryLimitMB: ..., maxServerMemoryMB: ...}
  tolerations:
  - {key: workload, operator: Equal, value: sqlop, effect: NoSchedule}
  resources:                        # default of every member; Guaranteed (requests == limits) recommended
    requests: {cpu: "31", memory: 238Gi}
    limits:   {cpu: "31", memory: 238Gi}
  memory:
    memoryLimitMB: 237568           # mssql.conf memory.memorylimitmb; >= 2048 (limits.memory - 4 GiB or less recommended)
    maxServerMemoryMB: 221184       # sp_configure; >= 1024 (memoryLimitMB - 8192 or less recommended)
  sqlConfig:                        # applied with sp_configure on every instance, drift corrected
    maxDegreeOfParallelism: 2
    costThresholdForParallelism: 50
    agentXPs: 1
  mssqlConf:                        # extra [section] key=value pairs; hadr.hadrenabled is forced to 1
    telemetry.customerfeedback: "false"
  traceFlags: []                    # e.g. 9567 (seeding compression) if the scale test says so
  storage:
    storageClassName: csi-cinder-high-speed-gen2
    size: 3Ti                       # grow-only, online (section 5.6)
    reclaimPolicy: Retain
  endpoint:
    port: 5022
    certificateValidity: 8760h
    renewBefore: 720h
  backupCredential:                 # CREATE CREDENTIAL on every instance (BACKUP/RESTORE TO URL)
    url: s3://s3.us-east-va.io.cloud.ovh.us/squiderp-oms-attachments
    secretRef: {name: sql-backup-s3}   # keys AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
  serverLogins:                     # non-tenant logins, same SID on every instance
  - name: prometheus
    secretRef: {name: sqlop-login-prometheus}
    serverPermissions: ["VIEW SERVER STATE", "VIEW ANY DEFINITION"]
  - name: sqlop_backup
    secretRef: {name: sqlop-login-backup}
    serverRoles: []
    serverPermissions: ["VIEW SERVER STATE"]
    databaseRolesInEveryGroup: [db_backupoperator]
  failover:
    automatic: true
    probeIntervalSeconds: 2
    probeFailureThreshold: 3
    sessionTimeoutSeconds: 10       # SESSION_TIMEOUT of every replica of every group; 5..600, default 10 (section 4.5)
    maxParallelRoleChanges: 8       # per instance
    reprotectAfter: 30m             # Standard mode only: wait this long for a lost member before re-seeding elsewhere
    fence:
      leaseDurationSeconds: 15
      renewIntervalSeconds: 3
      safetyMarginSeconds: 5
  seeding:
    maxConcurrentPerInstance: 2
  maintenance:
    windows:                        # primary moves for rebalance/upgrade only inside these
    - {days: [Sat], start: "06:00", end: "10:00", timeZone: UTC}
    maxPrimaryMovesPerWindow: 30
  network:                          # see 12-network-isolation.md
    clients:
    - name: monitoring
      namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
      podSelector: {matchLabels: {app.kubernetes.io/name: mssql-exporter}}
    backupEgress:
      hostnames: [s3.us-east-va.io.cloud.ovh.us]
      cidrs: []
      port: 443
status:
  observedGeneration: 7
  phase: Ready                      # Pending | Bootstrapping | Ready | Degraded | RollingOut
  edition: Enterprise Edition: Core-based Licensing (64-bit)   # what SERVERPROPERTY('Edition') reports
  productVersion: 17.0.5005.3
  members:
  - name: a
    pod: sqlop-tier1-a-0
    node: sql-r3-256-node-1a2b3c
    podIP: 10.2.214.4
    image: ghcr.io/squiderp/mssql-server-fts@sha256:c154...
    ready: true
    reachable: true                 # operator TDS probe
    lastProbe: "2026-11-17T21:00:02Z"
    consecutiveProbeFailures: 0
    fenceLease: {holder: sqlop-tier1-a-0, renewTime: "2026-11-17T21:00:01Z", armed: true}
    primaries: 28
    secondaries: 29
    draining: false
    endpointCertificateNotAfter: "2027-11-17T00:00:00Z"
    configDrift: []                 # sp_configure/logins/credential differences found and fixed
  conditions:
  - {type: Ready, status: "True"}
  - {type: PeerLinks, status: "True", message: "6/6 replica links CONNECTED"}
  - {type: OperatorReachability, status: "True"}
  - {type: BackupEndpoint, status: "True", message: "RESTORE HEADERONLY from URL ok 20:07Z"}
  - {type: NetworkPolicyApplied, status: "True"}
  - {type: RolloutInProgress, status: "False"}
```

Rules enforced by validation (CEL in the CRD, plus controller checks):
- `members` has exactly 3 entries, names immutable. Scale-out (SQLOP-19, [18-scale-out.md](18-scale-out.md)): the API
  accepts 2..16 members, `spec.placement`, `spec.rebalance`, `spec.scaleOut`; the name rule moved from CEL to the
  controller (no removal of an undrained member, no reuse of a removed name); until the instance-set behaviour is
  installed the controller still runs exactly 3 pinned members and reports any other set invalid.
- Sizing (owner decision 2026-11-23, OQ-06/OQ-08 quoted in [16-dev-cluster-findings.md](16-dev-cluster-findings.md)
  D6, SQLOP-18: the user's CPU/memory are taken as given and never rewritten), checked on the set-wide
  default (even when every member overrides it) and on every member's effective size
  (`spec.members[].resources` / `.memory` when set, else `spec.resources` / `spec.memory`):
  - refused, only for a value SQL Server itself cannot start with or a spec that cannot be scheduled:
    `memoryLimitMB < 2048`, `maxServerMemoryMB < 1024`, a request above its limit;
  - recommended (condition `SizingBelowRecommended=True` and a Warning event when not met, never
    refused): cpu and memory limits set, `requests == limits` (Guaranteed QoS; limits without
    requests count as equal, the API server defaults them), `limits.memory >= memoryLimitMB + 4096 MiB`,
    `maxServerMemoryMB <= memoryLimitMB - 8192` (above `memoryLimitMB` SQL Server caps it; the
    warning says so). Today's live numbers meet them (221184 / 237568 /
    238Gi, `topology.txt`, `cr.txt`).
- `edition` changes are rejected (an edition change is a new set plus moves; basic groups cannot be
  upgraded in place, see [07-editions.md](07-editions.md)).
- `image` must contain `@sha256:`.

### Staged rollout (image, resources, mssql.conf)

Each member's StatefulSet uses `updateStrategy: OnDelete`. The operator, not the StatefulSet controller,
decides when a pod restarts. For each member in order (fewest primaries first):
1. Wait for a maintenance window if any primary must move (resources-only changes on a member with no
   primaries need no window).
2. Drain the member: planned failover of every primary on it (section 4.2), one group at a time, at
   most `maxParallelRoleChanges`.
3. Enterprise (3 replicas): nothing to do; every group keeps one synchronous secondary while the member
   restarts. Standard mode: for each group whose standby is on this member, record the member as not
   promotable and set REQUIRED to 0 on the primary (section 4.3).
4. Delete the pod. Wait until it is Ready, the instance is reachable, and every group on it is back to
   SECONDARY and SYNCHRONIZED; then set REQUIRED back to 1 and mark promotable.
5. Next member. After the last member, rebalance to the preferred layout in the next window.

Version order rule for image upgrades: a group's primary may move to an upgraded member only when the
member it leaves is the one being upgraded now. Log can flow from an older primary to a newer secondary,
not the other way round [verified: standard rolling-upgrade behaviour of availability groups; the
mixed-version window is covered by test T21].

## 1.3 SQLDatabaseGroup

One per database (per tenant, plus ECP databases; why per tenant on Enterprise: README, "Why one group per
tenant on Enterprise"). It owns the availability group, the database's
membership in it, the client Service and EndpointSlice, the tenant login(s), and the per-group part of
the NetworkPolicy client list.

```yaml
apiVersion: sqlop.digitaldisruptors.tech/v1alpha1
kind: SQLDatabaseGroup
metadata:
  name: oms-skoolkraft
  namespace: sqlop
  finalizers: [sqlop.digitaldisruptors.tech/group]
spec:
  instanceSet: tier1
  databaseName: OMS_SkoolKraft          # immutable
  availabilityGroupName: AG_OMS_SkoolKraft   # defaulted, immutable
  replicas: 3                            # Enterprise default 3 (2 allowed). Standard mode: must be 2
  placement:
    members: [a, b, c]                   # one replica per member. Standard mode: exactly 2 members
    preferredPrimary: b
  requiredSynchronizedSecondaries: 1     # steady-state value; 0 only with annotation sqlop.digitaldisruptors.tech/allow-unprotected
  readableSecondary: false               # available on Enterprise, off by default (nothing reads the standby); rejected on Standard
  seeding:
    mode: Automatic                      # Automatic | Manual (pre-restored copies, used by moves)
    timeout: 2h
  bootstrap:
    mode: New                            # New | RestoreFromURL | Adopt
    restoreFromURL: null                 # {fullURL, diffURL, logURLs[] or logPrefix, stopAt}
  service:
    name: sql-oms-skoolkraft             # defaulted
    port: 1433
  clients:                               # merged into the instance set NetworkPolicy
  - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: skoolkraft}}
  logins:
  - name: oms_skoolkraft
    databaseRoles: [db_owner]
    secret:                              # written by the operator
      namespace: skoolkraft
      name: oms-sql-login
    rotation: {slot: A}                  # A | B, see 06-logins.md
  weight: 3                              # placement weight; heavy writers 3, normal 1
  deletionPolicy: Retain                 # Retain | Drop
status:
  observedGeneration: 4
  phase: Healthy        # Pending | Bootstrapping | Seeding | Healthy | Exposed | FailingOver | Blocked | Removing
  generation: 12        # operator epoch for this group; bumped before every role or membership change
  primary: b
  primaryPod: sqlop-tier1-b-0
  endpointTarget: 10.2.212.4             # what the EndpointSlice currently holds ("" = no endpoint)
  sequenceNumber: "68719484997"          # sys.availability_groups.sequence_number seen on the primary
  requiredSynchronizedSecondaries: 1     # value currently in effect on the primary
  replicas:
  - member: b
    role: PRIMARY
    connected: true
    synchronizationState: SYNCHRONIZED   # database-level, local view
    promotable: true
    lastHardenedLSN: "123456000000123400001"
    sequenceNumber: "68719484997"
  - member: c
    role: SECONDARY
    connected: true
    synchronizationState: SYNCHRONIZED
    promotable: true                     # false while it may miss commits (disconnected, seeding, exposed periods)
    lastHardenedLSN: "123456000000123400001"
    sequenceNumber: "68719484997"
  - member: a
    role: SECONDARY
    connected: true
    synchronizationState: SYNCHRONIZED
    promotable: true
    lastHardenedLSN: "123456000000123400001"
    sequenceNumber: "68719484997"
  transition: null                       # set during a role change, see 03-correctness.md
  #  {id, kind: Planned|Unplanned|Reprotect|Rebalance, from: b, to: c, generation: 13,
  #   step: OldPrimaryOffline, startedAt, reason}
  exposedSince: null                     # when REQUIRED went to 0 (single copy)
  seeding: null                          # {target: c, startedAt, bytesTransferred, estimateComplete}
  lastFailover: {at: "2026-11-20T03:12:44Z", from: c, to: b, kind: Unplanned, writeOutageSeconds: 34}
  lastLogBackup: "2026-11-17T20:45:07Z"  # written by the backup job (section 5.4)
  loginsReady: true
  conditions:
  - {type: Ready, status: "True"}             # primary ONLINE, READ_WRITE, endpoint set
  - {type: Protected, status: "True"}         # REQUIRED >= 1 and a promotable secondary exists
  - {type: Seeding, status: "False"}
  - {type: AtPreferredPrimary, status: "True"}
  - {type: Blocked, status: "False"}          # operator refuses to act automatically; human needed
```

Validation:
- `replicas == len(placement.members)`; `preferredPrimary` in `placement.members`.
- Enterprise (default): `replicas` 3 (or 2 by explicit choice), members distinct.
- Standard mode (`edition` Standard or StandardDeveloper): `replicas == 2`, `readableSecondary == false`.
- `databaseName`, `availabilityGroupName`, `instanceSet` immutable.
- `placement.members` may change only through the operator's own re-protection and rebalance paths or
  through a human edit; an edit triggers a membership change (section 4.4), never an immediate role change.

Default placement (when `placement` is omitted): Enterprise with 3 replicas puts a replica on every member
and chooses `preferredPrimary` so that the summed `weight` of primaries is balanced across a, b and c.
Heavy writers (ZubiiKids, Shell-Headquarters, SkoolKraft, `weight: 3`) get three different primaries.
Standard mode instead balances the six ordered (primary, standby) pairs a->b, a->c, b->a, b->c, c->a, c->b. The balance is then
written into `spec.placement` so the layout is explicit and reviewable in git.

## 1.4 SQLDatabaseMove (migration only, SQLOP-9)

Drives one tenant from OMS_AG to the new tier. Spec and phases are in [08-migration.md](08-migration.md).

## 1.5 Instance-level state the operator keeps identical on all members

Logins, credentials and system settings are per instance and are not replicated by an availability group
[verified: incident 2026-10-12, `project_oms_ag_crash_repair_oct12_2026.md`]. The instance set controller
reconciles on every member, on start and every 5 minutes:
- `sp_configure`: max server memory, MAXDOP, cost threshold, Agent XPs (today's values from
  `topology.txt`).
- Database master key, endpoint certificate, peer certificates and certificate logins, endpoint
  `CONNECT` grants (section 9.2, SQLOP-4).
- `CREATE CREDENTIAL [s3://...]` for BACKUP/RESTORE TO URL (today one credential exists on the live
  instance, `instance.txt`).
- Server logins from `spec.serverLogins` and tenant logins from every group (same SID, same password).
- Trace flags (`DBCC TRACEON (..., -1)`) and mssql.conf through the ConfigMap.
Drift is corrected and listed in `status.members[].configDrift`.
