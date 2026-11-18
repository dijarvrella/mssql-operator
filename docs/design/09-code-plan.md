# 9. Code plan

The owner has asked for implementation to follow this design. Each backlog item below is written so a
worker can implement it without further design: scope, files, types, behaviour, tests, acceptance. Items
depend on each other in the order given; SQLOP-4 and SQLOP-7 can run in parallel after SQLOP-3, and SQLOP-8
starts its harness in parallel with SQLOP-5.

## 9.1 What v0.46 gives us

| v0.46 part | Location | Decision | Reason |
|---|---|---|---|
| Kubebuilder scaffolding, manager, metrics, RBAC generation | `cmd/main.go`, `config/` | Keep, rename | Standard |
| Leader election | `cmd/main.go:62-73, 166-171` | Keep, new ID | Needed (3.1) |
| StatefulSet builder for one instance | `internal/controller/sqlserverinstance_controller.go:316-475` | Keep as basis for the member StatefulSet | fsGroup, env, mssql.conf, PVC template are right |
| mssql.conf rendering | `sqlserverinstance_controller.go:534-576` | Keep | |
| PVC reclaim policy and online grow | `sqlserveravailabilitygroup_controller.go:2695-2830`, `internal/controller/storage_helpers.go` | Keep, move to instance set | Works on Cinder; add an in-pod `df` check (the 2026-11-10 resize lesson) |
| T-SQL identifier helpers | `internal/sqlutil/agscripts.go:44-68` | Keep, widen: bracket-quote any name (database names contain `-`) | |
| Master key, certificate, endpoint, cert login, CONNECT grant builders | `agscripts.go:238-317` | Keep; switch certificate exchange from file copy to `CREATE CERTIFICATE ... FROM BINARY` | No pod exec needed |
| JOIN builder | `agscripts.go` `JoinAGSQL` | Keep with idempotency guard | |
| Seeding DMV query | `ActiveAutomaticSeedingSQL`, `sqlserveravailabilitygroup_controller.go:2069` | Keep | |
| Certificate expiry monitor | `:2831-2915` | Keep, add rotation (SQLOP-4) | |
| `sp_server_diagnostics` evaluation | `:2361-2447`, `internal/sqlutil/executor.go:147-220` | Keep logic, call over TDS | Gray-failure detection |
| Upstream lessons | `docs/LESSONS.md` | Keep as reference | |
| Pod-exec SQL executor | `internal/sqlutil/executor.go:69-145` | **Replace** with TDS client | Depends on API server and kubelet for every statement; no typed errors; partitions look like SQL failures |
| AG controller (bootstrap once, listener by label, failover, 41104 handling) | `sqlserveravailabilitygroup_controller.go` (2,944 lines) | **Replace** | One CR = own pods; setup runs once; see unsafe list |
| AG and Instance CRD types | `api/v1alpha1/*` | **Replace** by new kinds | |
| Webhooks | `internal/webhook/v1alpha1/*` | **Drop**; validation moves to CEL rules in the CRDs plus controller checks | Webhooks are off in our install (`ENABLE_WEBHOOKS=false`); CEL needs no cert-manager |
| e2e tests and `testing/` scripts | `test/e2e`, `testing/` | Reuse patterns for SQLOP-8 | |

### Unsafe in v0.46 (must not survive into our code)

1. `preStop` picks a target with `SELECT TOP 1` without ORDER BY and runs non-forced `FAILOVER`, which does not
   demote on EXTERNAL groups; its role query is not filtered by group, so on a shared instance it reads an
   arbitrary group's role (`internal/controller/ag_helpers.go:69-98`).
2. Automatic failover sends non-forced `FAILOVER` to the target with no demotion or fence of the old primary
   (`sqlserveravailabilitygroup_controller.go:2639-2650`, `:2239-2240`).
3. Failover target = first candidate in pod order with "best effort" fallbacks to not-HEALTHY or unreachable
   replicas (`:1549-1615`).
4. Bilateral HADR endpoint restart on 41104 (`:1877-1950`, `agscripts.go:185-197`): instance-wide on shared
   instances.
5. `ALTER AG OFFLINE` on a replica that reports PRIMARY in reaction to 41104 without checking sequence numbers
   (`:1892-1903`).
6. `dropAGOnAllReplicas` in the bootstrap retry path (`:887-913`, `:988-1007`), reachable again whenever
   `status.initializationComplete` is lost.
7. Controller owner references from the CR to StatefulSet, Services, ConfigMap (`:316, 334, 383`): deleting the
   CR deletes the database pods.
8. Labelling the new primary before un-labelling the old (`:563-575`): two pods behind the listener.
9. Readiness probe that marks the whole pod NotReady when any primary database is not ONLINE
   (`ag_helpers.go:135`): on a shared instance one broken database would pull all primaries out of service and
   start a whole-instance failover.
10. `PublishNotReadyAddresses: true` on the listener (`:430`) combined with label-based selection.
11. In-memory recovery timers (`reseatFirstFailureTime` sync.Map) that reset on operator restart.

## 9.2 Target package layout

```
api/v1alpha1/                 sqlinstanceset_types.go, sqldatabasegroup_types.go, sqldatabasemove_types.go (CEL rules inline)
cmd/manager/main.go           operator
cmd/fence-agent/main.go       sidecar
internal/tds/                 TDS client: Exec(ctx, member, batch, args...) -> rows, typed SQLError{Number}
internal/tsql/                statement builders (from internal/sqlutil/agscripts.go), all identifiers bracket-quoted
internal/observe/             per-member poller -> in-memory snapshot -> events to group reconciler
internal/instanceset/         SQLInstanceSet reconciler (members, config, certs, logins, netpol, rollout)
internal/group/               SQLDatabaseGroup reconciler and its state machine (transitions table)
internal/failover/            promotion preconditions P1-P5, planned/unplanned sequences, steps as functions
internal/placement/           default placement and rebalance planner
internal/fence/               Lease logic shared by operator and agent
internal/netpol/              NetworkPolicy generator and change guard
internal/logins/              login reconciliation and Secret writer
internal/move/                SQLDatabaseMove reconciler (SQLOP-9)
test/chaos/                   failure-test harness (SQLOP-8)
```

## 9.3 SQLOP-3: rename module, API group, and CI

Scope: mechanical rename and CI. No behaviour change.
- `go.mod` module `github.com/dijarvrella/mssql-operator`; update all imports (20 Go files import
  `github.com/anocentino/sql-on-k8s-operator`).
- `PROJECT`: domain `digitaldisruptors.tech`, group `sqlop`, projectName `mssql-operator`, repo path.
- API group `sqlop.digitaldisruptors.tech` in `api/v1alpha1/groupversion_info.go:30`; regenerate CRDs and RBAC
  (`make manifests generate`); rename `config/crd/bases/*` accordingly.
- Every string `mssql.microsoft.com` (81 occurrences in `.go`/`.yaml`) to `sqlop.digitaldisruptors.tech`:
  finalizer, labels (`ag-role`), leader election ID `mssql-operator.sqlop.digitaldisruptors.tech`.
- Namespace `sqlop-system`, name prefix `mssql-operator-` in `config/default/kustomization.yaml`.
- Image `ghcr.io/dijarvrella/mssql-operator` (Q11), pinned by digest in deploy manifests.
- NOTICE: keep the upstream Apache-2.0 attribution and add "Modified by ..."; keep `LICENSE`.
- CI (`.github/workflows/ci.yaml`): on pull request and push to main: `make lint`, `make test` (envtest),
  `go vet`, `govulncheck ./...`, `make build`, `make manifests` + `git diff --exit-code` (generated files
  committed), a check that `grep -r "mssql.microsoft.com\|anocentino" --include=*.go --include=*.yaml .`
  returns nothing outside `NOTICE` and `docs/`. `release.yaml`: on tag `v*`, build and push the image,
  attach `dist/install.yaml` with the digest.
Acceptance: CI green on the PR; `make deploy` into a kind cluster creates CRDs only in group
`sqlop.digitaldisruptors.tech`; the old kinds still compile (deleted in SQLOP-4/5).

## 9.4 SQLOP-4: instance set controller

Scope: `SQLInstanceSet` type and reconciler, TDS client, fence agent binary (lease renewal only; self-fence
logic lands in SQLOP-6), NetworkPolicies.
1. Types per section 1.2 with CEL validation rules listed there. Remove `SQLServerInstance` kind and webhook.
2. `internal/tds`: `github.com/microsoft/go-mssqldb`; connection per member to pod IP:1433, encrypt on,
   certificate pinned to the member's generated TLS cert; 3 s connect timeout; `Exec` wraps a batch and
   returns `*SQLError` with number, state, message; helper `ExternalCluster(batch)` prefixes the session
   context statement. Unit tests against a SQL Server container (testcontainers) in CI.
3. Member StatefulSets `sqlop-<set>-<member>` (1 replica, `OnDelete`, nodeSelector from member,
   required pod anti-affinity on `kubernetes.io/hostname` against other members, tolerations,
   `terminationGracePeriodSeconds: 600`, Guaranteed resources, env `MSSQL_PID`, `ACCEPT_EULA`,
   `MSSQL_ENABLE_HADR=1`, `MSSQL_SA_PASSWORD` from secret, imagePullSecrets, fence-agent sidecar, preStop
   calling the agent's `/drain`). Readiness = a local TCP connect to 1433 (no credentials); no liveness and no startup probe (the kubelet never restarts SQL Server). No owner references; label
   `sqlop.digitaldisruptors.tech/instance-set`.
4. Headless Service `sqlop-<set>-hadr` (1433, 5022, `publishNotReadyAddresses`), ConfigMap with mssql.conf
   (`memory.memorylimitmb`, `hadr.hadrenabled=1`, `spec.mssqlConf`), PDB `maxUnavailable: 0`.
5. Instance bootstrap per member, idempotent: master key (password in Secret `sqlop-<set>-dmk`).
   **As built (SQLOP-4):** each member's endpoint certificate is created *inside SQL Server*
   (`CREATE CERTIFICATE [sqlop_ep_<member>] WITH SUBJECT ..., EXPIRY_DATE ...`), so the private key never leaves
   the instance (importing a key generated in Go would need Microsoft's PVK format). The operator reads only the
   public part (`CERTENCODED`) and shares it through ConfigMap `sqlop-<set>-endpoint-certs`; peers install it with
   `CREATE CERTIFICATE [sqlop_peer_<m>] FROM BINARY = 0x...`, a login `FROM CERTIFICATE` and
   `GRANT CONNECT ON ENDPOINT`. A member rebuilt from an empty volume gets a new certificate; its peers are
   reconfigured in the same or the next reconcile (about 1 s), and the set is not Ready while any member trusts a
   stale peer certificate. The endpoint
   `CREATE ENDPOINT [sqlop_hadr] STATE = STARTED AS TCP (LISTENER_PORT = 5022) FOR DATABASE_MIRRORING (ROLE = ALL, AUTHENTICATION = CERTIFICATE [sqlop_ep_<member>], ENCRYPTION = REQUIRED ALGORITHM AES)`
   is reconciled (port, certificate, state); a pre-existing mirroring endpoint with another name is reported
   (condition EndpointConflict) and left alone.
   **Certificate rotation moves to SQLOP-6:** new certificate created alongside, peers learn it first, endpoint
   switched with `ALTER ENDPOINT ... AUTHENTICATION = CERTIFICATE`, only on a member with zero primaries.
6. Instance configuration reconcile (section 1.5): sp_configure, trace flags, `CREATE CREDENTIAL` for S3,
   `serverLogins`; drift recorded in status.
7. `internal/observe` poller: one goroutine per member, every `probeIntervalSeconds`, one batch returning
   instance health, `sp_server_diagnostics` summary (every 5th probe), and for all groups on the member:
   group name, local role, sequence_number, REQUIRED value, each replica's connected state, each local
   database's state, synchronization state, `last_hardened_lsn`, suspend reason, seeding rows. Results in a
   snapshot keyed by group; changes are pushed into the group reconciler through a `source.Channel`.
   Probe failures counted per member; Suspect after threshold.
8. NetworkPolicies per section 12 with the change guard; resolver for backup host names.
9. Staged rollout per section 1.2 (needs SQLOP-6's planned failover for members with primaries; until then
   the rollout refuses to restart a member holding primaries).
10. Fence agent: renews `sqlop-fence-<pod>` Lease every 3 s; exposes `/peer` and `/drain`; writes
    `armed` after the first renewal. No killing yet.
Tests: envtest for object generation and validation; kind with 3 workers and a SQL Server Developer image for
bootstrap (endpoints connect, certificates, logins identical, drift fixed after manual change).
Acceptance: a 3-member set comes up from empty in kind; each member reports the endpoint STARTED and peer
certificate logins; deleting a member pod brings it back with identical config; deleting the
`SQLInstanceSet` leaves pods and PVCs in place (finalizer waits for the confirm annotation).

## 9.5 SQLOP-5: per-database group controller

Scope: `SQLDatabaseGroup` type, group creation, seeding, Services/EndpointSlices, membership changes,
deletion; no automatic failover yet (planned moves only through SQLOP-6).
1. Types per section 1.3 with CEL rules. Remove `SQLServerAvailabilityGroup` kind, controller, webhook,
   `ag_helpers.go`.
2. Phase machine in `internal/group` as a table of (phase, observation) -> action. Every action that changes
   SQL roles or membership first performs `bumpGeneration(ctx, group, transition)` (status update with
   resourceVersion precondition; returns error on conflict); actions are idempotent and resumable from
   `transition.step`.
3. Bootstrap modes New / RestoreFromURL / Adopt (section 4.5), CREATE AVAILABILITY GROUP with `BASIC` on
   Standard editions (default Enterprise: no BASIC, 3 replicas), JOIN, GRANT CREATE ANY DATABASE, SET ROLE = SECONDARY from RESOLVING, seeding with the
   `sqlop-seed-<group>` Lease and the `sqlop-backup-<group>` check, `maxConcurrentPerInstance`, then REQUIRED 1
   and `promotable: true`.
4. Pre-join stale-name check on the target member (section 4.4 rule); refuse to join over an existing database
   unless it is a recorded stale copy.
5. Service + EndpointSlice per section 2.3; endpoint only after ONLINE + READ_WRITE on the generation holder.
6. Membership change (`placement.members` edit or re-protection): REMOVE REPLICA / ADD REPLICA / JOIN as in
   4.4.
7. Deletion with finalizer and confirm annotation (4.6).
8. Default placement planner (`internal/placement`): Enterprise default: balance primaries by weight
   over a, b, c with a replica on every member; Standard mode: six ordered pairs; writes the
   result into spec.
9. Status: all fields of section 1.3; conditions Ready, Protected, Seeding, AtPreferredPrimary, Blocked.
10. Metrics: `sqlop_group_phase`, `sqlop_group_exposed_seconds`, `sqlop_group_generation`,
    `sqlop_seeding_bytes`, `sqlop_role_change_duration_seconds{kind}`.
Acceptance: in kind with EnterpriseDeveloper (and StandardDeveloper for the secondary mode): create 20 groups, all reach Healthy with
REQUIRED 1; Service resolves to the primary; deleting a group without the annotation does nothing; with it,
the database is backed up then dropped per policy.

**As built (SQLOP-5, PR "SQLOP-5 Database group controller").** `internal/group`:
`SQLDatabaseGroup` (CEL: instanceSet, databaseName, availabilityGroupName immutable); bootstrap Adopt
only, with refusals DatabaseMissing, DatabaseNotOnline, NotFullRecovery, InAnotherGroup, NoLogChain and
StaleCopy (any same-named database on another placement member; with manual seeding a RESTORING copy is
accepted); CREATE with BASIC on Standard; JOIN one member per reconcile, SET ROLE = SECONDARY from
RESOLVING; REQUIRED raised to the spec value once enough secondaries are SYNCHRONIZED; generation written
with an optimistic lock before every role- or membership-changing statement (a conflict means no
statement); selector-less Service `sql-<group>` and EndpointSlice `sql-<group>-primary` with 0 or 1
address (emptied on two primaries, a database not ONLINE/READ_WRITE, or any transition); seeding bound
and Lease handshake (section 5.7); planned move OFFLINE -> FORCE_FAILOVER_ALLOW_DATA_LOSS -> SET ROLE =
SECONDARY -> RESUME only with `SQLInstanceSet.spec.failover.plannedMoves=true` (default false), requested
by annotation `sqlop.digitaldisruptors.tech/move-primary-to=<member>` or by the restart coordinator
(`move-primary-off`); an aborted move is not retried by itself. The real restart coordinator replaces the
stub: it counts primaries from the groups' recorded status (written from each member's own role), treats
stale (> 2 min), in-transition or unrecorded state as unknown and refuses, refuses when the member's own
probe disagrees, and with planned moves off refuses while the member holds any primary.

Divergences from the plan above (each a follow-up, none silently assumed):
- Bootstrap New and RestoreFromURL are not built; Adopt only (the migration restores the database first).
- Membership change (item 6) is not built: a difference between `placement.members` and the group's
  replicas blocks with `MembershipChangeNotSupported` and changes nothing.
- No placement planner (item 8): `placement.preferredPrimary` is required in the spec; the 28 / 27 / 28
  split comes from the SQLOP-10 placement plan.
- Deletion leaves the availability group, the database, the Service and the EndpointSlice in place
  (finalizer + confirm annotation only); backup-then-drop per policy is SQLOP-9.
- Conditions: Valid, Ready, Protected, Blocked, SeedingQueued, PlannedMove; no AtPreferredPrimary or
  Seeding condition yet (phase Seeding and the per-replica sync state carry it). No metrics yet (item 10).
- REQUIRED is only raised by this controller; lowering after a replica loss belongs to SQLOP-6.
- `promotable` is "connected, SYNCHRONIZED, not suspended" as seen by the primary; the LSN and sequence
  bookkeeping for unplanned promotion is SQLOP-6.
- Client NetworkPolicy stays on the instance set (all clients of a tier reach all members on 1433);
  per-group client rules would multiply policies by 85 and are not needed for correctness.
- The inherited `SQLServerAvailabilityGroup` kind is not removed here: since SQLOP-5 PR A it is not
  installed or registered by default (`config/legacy`); deleting its code is a later clean-up.

After the review of PR #13 (same item):
- Client address withdrawn only on positive evidence; an unobserved primary keeps it
  (`PrimaryUnobserved`); members are observed whenever they have a pod IP, `Configured` gates only
  JOIN and bootstrap (section 2.3, 13.4).
- Planned move: target re-checked from a fresh read immediately before every OFFLINE (also on
  resume); after OFFLINE the members' local last hardened LSNs are compared and the target is promoted
  only if it is not behind the old primary or any other candidate copy; LSNs before and after are kept
  in `status.transition.evidence` and in Events. Every step is judged by observed roles, resumable, and
  timed from `transition.stepStartedAt`; nobody-primary states raise sticky Blocked reasons with the
  manual statements (13.4). Gated by `--allow-planned-moves` (13.3).
- One group per (set, database) and per (set, AG name), checked in the controller (the bootstrapped or
  older object wins; the newer shows `Conflict` and does nothing). **Not enforced at admission:** CEL
  cannot see other objects and webhooks are not installed; a ValidatingAdmissionPolicy cannot list
  objects either. Follow-up if needed: a webhook.
- `status.availabilityGroupName` recorded once the group is observed with a PRIMARY (not when CREATE
  is sent: a failed CREATE is retried, `CreateFailed` carries the SQL error) and used from then on;
  the spec field cannot change afterwards (CEL on the object root).
- Round 2: the address is also withdrawn when the recorded primary's pod has a new IP or none; the
  manual-recovery text follows the observed state (13.4 wording rule); the promotion decision no
  longer uses the old primary's LSN (3.5.1); seeding rows count for at most 2 h.
- Seeding bound by per-member slot Leases taken before JOIN; seed Lease only while a seed actually runs.
- Coordinator honours `maxParallelRoleChanges`; instance set events requeue groups only on spec or pod
  IP changes.
- Follow-up (not in SQLOP-5): narrow the group controller's RBAC to a namespaced Role in the SQL
  namespace (Services, EndpointSlices, Leases, the sa Secret), instead of the ClusterRole rules
  generated today.

## 9.6 SQLOP-6: failover and fencing

Carried over from the SQLOP-4 review (see 04-operations.md section 4.9): automatic recovery of an outdated
member that never became healthy (through `Coordinator.PrepareRestart`, primaries from the groups' recorded
state, sustained unhealthiness, never healthy at this revision, unknown never zero), and endpoint repair for
at most one member per reconcile while the other members are healthy (R3, also for SQLOP-5).

Scope: everything in section 3 and 4.1-4.3, 4.7, rollout integration.
1. `internal/failover`: `CheckPreconditions(group, target, snapshot) error` implementing P1-P5 exactly; each
   failure is a distinct error type logged and surfaced in an Event.
2. Planned sequence (3.5) as ordered steps `EmptyEndpoint, OldPrimaryOffline, VerifyOldResolving, ForcePromote,
   OldToSecondary, Resume, WaitWritable, SetEndpoint, Finish`, each recorded in `transition.step` before it runs.
   Timeouts: OFFLINE 60 s, promote 30 s, writable 120 s; on timeout at OldPrimaryOffline with the old still
   PRIMARY: restore endpoint to old and end the transition (no role change).
3. Unplanned sequence (3.6) with the variant chosen by T03 behind a constant (`U1`/`U2`); member Suspect
   logic with the peer cross-check; throttle `maxParallelRoleChanges`; heavy writers first.
4. Standby-loss handling (Exposed), REQUIRED restore when synchronized, `reprotectAfter` timer persisted in
   status (not in memory), log-space early trigger.
5. Returning-replica handling (3.7): sequence-number comparison, per-group OFFLINE, SET ROLE, RESUME,
   DROP AVAILABILITY GROUP for removed replicas, stale-copy rule; Blocked on contradictions.
6. Endpoint restart allowed only with zero primaries on the member, rate limited.
7. Drain/undrain and the agent `/drain` handshake (4.3); rebalance planner with windows and the
   `rebalance-now` annotation (4.7); `move-primary-to` annotation (4.2); rollout integration (1.2).
8. Fence agent self-fence logic (3.4) and operator-side lease expiry check (P4b), plus `force-promote`
   annotation handling with an Event recording the loss window.
9. Operator Deployment with 2 replicas, anti-affinity, not on SQL nodes.
Acceptance: T01-T15 and T29 pass in mode E (production) on the scratch cluster, and the E/S cases also in
mode S (section 10).

Carried forward to SQLOP-6 from the SQLOP-5 review (round 3):
- An edit of `spec.availabilityGroupName` between a successful CREATE and the first observation
  switches the controller to a name that does not exist and orphans the group (fails safe, cannot be
  undone): store the intended name in the bootstrap transition before CREATE, or refuse name edits
  while bootstrapping. **Fixed in SQLOP-7:** `status.bootstrapAvailabilityGroupName` is written with
  the bootstrap transition before CREATE and the CRD refuses name edits from then on.
- The 2 h seeding cap is not tied to progress (no last-activity column in
  `sys.dm_hadr_automatic_seeding`; physical seeding stats could provide it).
- The pre-promotion comparison should include every readable secondary, not only those SYNCHRONIZED
  at the check.

**SQLOP-6 part 1 as built (2026-11-18), what moved** (from the real SQL Server findings,
`14-real-sql-findings.md`, and the coordinator's later runs 44231864816, 44233465469):
- Step 2 above changed: the planned sequence is `EmptyEndpoint, OldPrimaryOffline, Promote,
  OldToSecondary, Resynchronize`, in `internal/group/move.go`, `offlineforce.go` and `ladder.go`.
  "Resume / WaitWritable / SetEndpoint / Finish" became one step `Resynchronize` running the ladder
  (`status.resync`, shared with normal operation): SET ROLE on every replica in the reconcile of the
  promotion (the old primary the same way), then RESUME gated on the end of the member's recovery and
  the new primary's suspension (run 44246701128), checked from the new primary after 2/5/15/30 s and
  awaited again if not SYNCHRONIZED, each RESUME recorded; then the
  copy-preserving rejoin (COPY_ONLY tail + the regular log chain from msdb, `chain.go`; DISK path
  `spec.rejoinBackupDisk` on the instance set for CI) or, only as the opt-in
  `spec.resync.reseedWithoutBackup`, drop-and-seed. Done when the new primary shows every replica
  CONNECTED, SYNCHRONIZED and not suspended, Done-degraded after 2 min (`ResyncIncomplete`). The
  address is published when the new primary accepts writes. Cheap steps run in one reconcile, each
  saved first. The seed Lease is held from the move's start until the ladder ends.
- Run 44239666531 (a write outage after a reported Done): Done only after the exit condition held
  for `DefaultResyncSettle` (30 s); a RECOVERING replica is waited for, not resumed (the wait counts
  from the end of recovery); the old primary goes through the same attempts (no immediate RESUME); "primary up, writes refused" ends the move `WritesRefused` and Blocked
  (never Done; REQUIRED never lowered by the operator); both views of every replica and every
  member's sequence number are recorded; `EpochChanged` reports a role change no operator step made.
- Every decision about suspension and synchronization uses the primary's rows (`followerState`,
  `secondaryStates`); status `synchronizationState` reports SUSPENDED; the coordinator's
  `RestartComplete` needs connected and SYNCHRONIZED from the primary's view. In normal operation the
  ladder acts only on a CONNECTED, suspended replica (bounded, no generation, no transition); a
  disconnected or seeding one is reported (`ReplicaDisconnected`), never acted on (review F1).
- Step 5 (returning replica, 3.7) is built for the provable case only (`internal/group/stale.go`):
  generation + epoch (high 32 bits of `sequence_number`) prove the legitimate primary; otherwise
  `TwoPrimaries` stays Blocked.
- The non-forced FAILOVER was tested as an alternative move sequence and rejected (3.5); nothing of it is
  in the product code.
- Standard edition: no REQUIRED statement, `Protected=False/EditionStandard`, planned moves refused
  (group and coordinator), section 7.
- Resource Governor client: the held session's per-read cap is the longest call on it (Exec 60 s) +
  5 s = 65 s; Observe 15 s + 5 s; errors keep their class instead of "connection failed".
- Still open for SQLOP-6 part 2: unplanned failover (3.6, U2 = REMOVE REPLICA for two replicas; the
  remaining secondary pointed at the new primary at once, 3.5.2), the fence agent, drain, rebalance.
- PR #27 re-review (01e4dd4), as built: D1 two flags default off (`--allow-automatic-resync`,
  `--allow-automatic-rejoin`) plus `spec.resync.automaticRejoin` default false, report-only otherwise;
  D2 only SUSPEND_FROM_PARTNER is resumed; long statements in tracked background jobs
  (`internal/group/jobs.go`; unify later with internal/move of PR #25) with a 15 s login cap on the
  connection; the seed Lease only from tail to attach, bounded, never for a remedy waiting for a
  person; Done needs every member's own database out of RECOVERING across the settle; the attempt
  clock pauses while a member cannot be read; a flap limit; 4326 confirmed from restore history;
  locked resends; the stale primary's SET ROLE only when it holds nothing beyond the fork.
- For SQLOP-9: the log backup job MUST honour the group's seed Lease, and restore-verify must skip
  `is_copy_only = 1` log backups (the operator's rejoin tails) when it builds its sequence.
- For SQLOP-9 (do not build here): a RESTORE path runs for minutes to hours and needs its own context
  bound and per-read cap; it must not reuse the group or Resource Governor `Exec` bound of 60 s.

## 9.7 SQLOP-7: logins

Scope: section 6 in full: `internal/logins`, tenant Secret writer with the restricted RBAC, slots A/B and
rotation, `serverLogins`, `DENY VIEW ANY DATABASE` option (`spec.logins[].hideOtherDatabases`, default true),
drift check with `PWDCOMPARE`. Never log a password, SID is not secret but kept in the same Secret.
Acceptance: logins identical (name, SID, password check) on all three members; after a planned failover the
tenant login connects to the new primary without remapping; rotation with a live client pool shows zero failed
connections until the old slot is disabled; a member rebuilt from an empty volume gets every login before any
group joins it.

**As built (SQLOP-7):** section 6.5, with its divergences. `internal/logins` (names, password, SID,
hash, statements, comparison; pure) and `internal/group/logins.go` (wiring into the group reconcile,
which already reads every member; logins never influence a role decision, only JOIN waits for them).

## 9.7a SQLOP-14: Resource Governor

**As built:** section 15. `internal/rg` (desired configuration, classifier, fingerprint, plan, TDS
access, metrics collector) and a second controller for SQLInstanceSet (`resourcegovernor`) that
installs one member at a time with login verification and an automatic rollback; the instance set
adds `remote admin connections` and the 1434 rule only with `resourceGovernor.remoteDAC`.
After review: tenant-path probe on every member, last-good restore of the whole tier, median and
re-probes, value revert for classifier-free plans, leftover pools. **For SQLOP-6:** promotion onto a
member requires the member's observed Resource Governor configuration to hold the group's workload
group with the current classifier (the group controller already refuses JOIN and CREATE otherwise:
`resourceGovernorReady`).

## 9.8 SQLOP-8: failure-test suite

Scope: section 10 harness and cases, in `test/chaos`, runnable against a scratch cluster with a kubeconfig
context passed explicitly (never the default context). Components: a ledger writer per database (Go, writes
monotonically increasing ids with the commit time; records every acknowledged id to a local file), a
write-probe that tries a write directly on every member's pod IP per database every 500 ms, a role watcher, a
fault injector (pod delete, `kill -STOP/-KILL` of `sqlservr` via the agent's debug endpoint enabled only by a
test flag, node power-off through the cloud API or `kubectl debug node` + `systemctl stop kubelet containerd`,
NetworkPolicy and `iptables` splits from a privileged DaemonSet, `fallocate` to fill disks, cgroup I/O
throttling). Reports per case: pass/fail per criterion, timings, operator and SQL error logs collected.
Acceptance: the suite runs end to end in one command and produces a report; all cases pass in both modes
before SQLOP-9 production use.

## 9.9 SQLOP-9: move tooling

Scope: section 8: `SQLDatabaseMove` type and reconciler (`internal/move`): restore chain discovery from S3
(list, HEADERONLY, LSN continuity), following, cutover SQL steps 3-10, reverse log shipping, rollback, status.
Plus the platform-repo changes listed in 8.8 as a separate checklist PR in the k8s repository: new backup
CronJobs with the seed/backup Leases, exporter targets, alerts on group conditions, chart value
`sql.secretName` and NetworkPolicy egress, provisioning/decommission scripts creating/deleting groups.
Acceptance: wave 0 rehearsal on the scratch cluster with a copy of a real tenant backup chain (restored from
S3, read-only credentials): cutover, verify, write, rollback with no lost row (T-MIG), then cutover again.

**As built (SQLOP-9, PR "SQLOP-9 Database move controller").** `internal/move` and
`api/v1alpha1/sqldatabasemove_types.go`: pre-seed from the source's msdb history (not an S3 listing),
cutover steps with a switch per source statement, the group created around the recovered copy, the way
back with log shipping at rollback time. Details, the statement table, the state table, the divergences
and the runbook: 08-migration.md 8.10-8.14. The platform-repo checklist of this item is not part of it.

## 9.10 Order and rough size

| Item | Depends on | Size [estimate] |
|---|---|---|
| SQLOP-3 | - | 1-2 days |
| SQLOP-4 | 3 | 1.5-2 weeks |
| SQLOP-7 | 4 (TDS, members) | 3-5 days |
| SQLOP-5 | 4 | 2 weeks |
| SQLOP-8 harness | 4 | 1 week, in parallel with 5 |
| SQLOP-6 | 5 | 2-3 weeks |
| SQLOP-8 cases | 6 | 1-2 weeks including fixes |
| SQLOP-9 | 5, 6, 7 | 2 weeks |
