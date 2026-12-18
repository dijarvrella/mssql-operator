# 13. Deployment notes

Rules for the first and every later apply of the operator's manifests to a cluster. None of this is
automated; the person applying checks it.

## 13.1 Before the first apply to any cluster

1. **Confirm that no objects of the legacy kinds exist under `sqlop.digitaldisruptors.tech`.** The inherited kinds
   (`SQLServerInstance`, `SQLServerAvailabilityGroup`) were renamed into this API group in SQLOP-3 and
   are no longer installed by default (SQLOP-5 PR A, `config/legacy`). If a cluster already has these
   CRDs or objects (from a test install of an earlier build), applying the default installer neither
   manages nor removes them, but someone could later enable the legacy controllers against them. Check:

   ```
   kubectl --context <ctx> get crd -o name | grep sqlop.digitaldisruptors.tech
   kubectl --context <ctx> get sqlserverinstances.sqlop.digitaldisruptors.tech,sqlserveravailabilitygroups.sqlop.digitaldisruptors.tech -A
   ```

   Expected: only `sqlinstancesets` and `sqldatabasegroups` CRDs (or none), and the second command
   reports that the resource types do not exist. Anything else: stop and ask; do not delete those
   objects as part of the install.
2. Confirm that the objects of the operator running today (the existing availability group and its
   pods) are in a different API group than `sqlop.digitaldisruptors.tech` and carry neither label
   `sqlop.digitaldisruptors.tech/instance-set` nor `sqlop.digitaldisruptors.tech/group`; the new operator's caches select by
   those labels and must see nothing of the old installation.
3. Pass `--context` explicitly on every command; never rely on the current context.

## 13.2 Every apply

- **Never apply with pruning** (`kubectl apply --prune`, `kustomize ... | kubectl apply --prune`, Argo CD
  `prune: true` or `Replace=true` on these resources). A pruning apply deletes what the manifest set no
  longer lists, and a CRD removed that way deletes every object of that kind, and with it the
  finalizers' protection: the custom resources go, while the StatefulSets, PVCs, Services and
  availability groups stay without an owner the operator recognises. Use plain `kubectl apply
  --server-side` of `dist/install.yaml` (or the kustomize output) and remove anything deliberately by
  name.
- Do not delete a CRD of this operator to "reinstall" it.
- In Argo CD, set `Prune=false` and `Delete=false` sync options on the CRDs and on the operator's
  namespace.

## 13.3 The planned-move flag

`SQLInstanceSet.spec.failover.plannedMoves: true` takes effect only when the operator runs with
`--allow-planned-moves`. The flag defaults to false and no manifest in this repository sets it. Without
it the set reports `PlannedMovesAllowed=False` (reason `RefusedWithoutFlag`, pointing at T01), every
move request is refused on the group (`PlannedMove` condition, Event), and the restart coordinator
refuses to restart a member that holds primaries. The planned move has never run on two real SQL
Servers: **add the flag only after T01 (planned move under load) and T03 (primary pod killed) pass in
the test environment**, and record the run in the work item.

Removing the flag (or setting `plannedMoves: false`) while a move is in progress stops it only while
that is still safe: before OFFLINE was sent, or while the old primary is still observed PRIMARY, the
move is aborted and the address returns to the old primary. A move already past OFFLINE (the old
primary observed RESOLVING) runs to the end, including resending FORCE_FAILOVER while its step is
young, because aborting there would leave nobody primary and the database without writes; finishing is
the direction that restores service. The move still blocks (and sends nothing) when any of its checks
fails.

The address is withdrawn by the move's first step itself, and only after every check that can abort
the move passed in that same pass: source observed PRIMARY, target ready, the gates, and neither the
source's nor the target's member checks failing (SQLOP-49). Until then the usual address rule applies.
A move is not started while the source's or the target's latest member check failed. An abort before
any role changed puts the address back on the old primary's current pod IP in the same pass, before
the abort is recorded, and the address is recorded with the cleared transition: when the old primary
does not answer it is put back only if it still has the IP the move withdrew (noted on the
EndpointSlice as `sqlop.digitaldisruptors.tech/withdrawn-for-move`); a new IP waits until it answers as
PRIMARY. A process stop between the two writes finds the move still recorded and aborts again.
(Prod 2026-12-18: the address was withdrawn, the source's checks then timed out, the move aborted
with no address recorded, and the group stayed without an address until a person patched it.)

Gates on the start of a move (SQLOP-50, issue #90). None of them sends SQL; a refused or waiting
request keeps its annotation unless said otherwise, and the `PlannedMove` condition and an Event say why.

- The start reads the source and the target again, bypassing the member-check cache, and checks the
  move on that reading. A move does not start while the source's or the target's member check failed
  less than 30 s ago (a flapping member).
- A target in `ASYNCHRONOUS_COMMIT` (as the primary reports it) is refused, whatever its
  synchronization state reads, and so is a target the slow-member detector judges `Slow`. A
  move-off (restart coordinator) picks neither an asynchronous copy nor a `Slow` or `Suspect` member.
- At most `spec.failover.maxParallelRoleChanges` (default 8) planned moves are open in a set at once,
  whoever asked for them; the rest wait (reason `Waiting`).
- After an aborted move the group's condition `MoveAborted` is True from the abort's time. The abort
  and the fact that its request is consumed are one locked write: if removing the request annotations
  then fails, the next pass removes them and starts nothing. A new request of that group waits 5
  minutes after the abort; the rebalance planner requests nothing for that group, and no primary move
  in the whole set, for 30 minutes. A move that completes later sets `MoveAborted` False.
- A request while the recorded primary is not observed is reported (`Waiting`, "not observed") and the
  address is left as it is. A request to move the primary to the member that already is the primary
  is refused and removed with a Warning. A `move-primary-to` naming another member than the move in
  progress is removed when that move ends, with a Warning (`MoveRequestDropped`) naming it.
- A step recorded by another operator process (before this one started) is timed from when this
  process first saw it when that is shorter, so a takeover by a process whose clock runs ahead does
  not abort or block at once.

`--slow-member-async` (off by default; `report`, `on`): with the slow-member detector on, a `Slow`
member's synchronous copy of a group led elsewhere is set to `ASYNCHRONOUS_COMMIT` on that group's
primary, only where other synchronous copies SYNCHRONIZED still meet REQUIRED; once the member is
`Healthy` it is set back. The member is recorded on the group (annotation
`sqlop.digitaldisruptors.tech/async-by-operator`) before the statement, and only recorded copies are
ever set back: a copy a person switched is left as it is. `report` only writes the group's
`SlowCopyAsync` condition and an Event saying what it would do. It runs in steady state only (no
transition, no copy change, no move request). It has not run on real SQL Server.

## 13.4 Until SQLOP-6: what a person sees and does

The group controller does no unplanned failover. The client address is withdrawn only on positive
evidence (section 2.3); a recorded primary that cannot be read keeps its address and shows
`PrimaryUnobserved` (since when). States in which nobody is primary, what the group shows, and what a
person does (every Blocked message names the statements, including the `external_cluster` session
context):

| State | Group shows | Address | Cleared when |
|---|---|---|---|
| Recorded primary answers but is not PRIMARY (RESOLVING after a restart, someone ran OFFLINE) and no member that answered is PRIMARY | Blocked `NoPrimary` with the manual steps per the wording rule below | withdrawn | exactly one member is PRIMARY |
| CREATE AVAILABILITY GROUP failed and nothing is observed on any member | Blocked `CreateFailed` with the SQL error; nothing recorded as bootstrapped; CREATE retried after 1 min | none yet | the group is observed (name recorded) |
| Planned move: OFFLINE sent, old primary can no longer be read (60 s from the step start) | Blocked `OldPrimaryUnobserved`; nothing promoted (its LSN is unknown) | withdrawn | the old primary answers (the move resumes from the observed roles) or a person promotes a member |
| Planned move: after OFFLINE the target's own last hardened LSN cannot be read, or another candidate copy is ahead or cannot be compared, for 60 s (the old primary's values are evidence only, section 3.5.1) | Blocked `TargetBehind` with the LSNs read and the manual statements | withdrawn | exactly one member is PRIMARY |
| Planned move: FORCE_FAILOVER sent, target not PRIMARY after 60 s | Blocked `PlannedMoveStalled` naming the target's manual statements; nothing is resent | withdrawn | the target (move completes) or another member (move ends) is PRIMARY |
| Group observed once (name recorded) but no member reports it while all answer | Blocked `GroupMissing`; never re-created | withdrawn | a person restores the group |
| Recorded primary cannot be read and another member reports PRIMARY | Blocked `PrimaryClaimedElsewhere` (possible split) | withdrawn | the recorded primary answers as not PRIMARY, or a person decides |
| Recorded primary cannot be read, nobody else PRIMARY, its pod still has the published IP | Pending, `PrimaryUnobserved` reason `NotObserved` (since when); no statement runs | **kept** (clients fail fast against a dead primary) | the primary answers |
| Recorded primary cannot be read and its pod has a new IP, or no pod | Pending, `PrimaryUnobserved` reason `PodIPChanged` / `NoPodIP` | withdrawn; the new IP is published once the member answers as PRIMARY | the member answers as PRIMARY |
| Two members report PRIMARY | Blocked `TwoPrimaries` | withdrawn | one remains |

**Wording rule for the manual steps.** The text says "Nobody is primary" only when every member of
the group answered in this reconcile and none reports PRIMARY. When any member cannot be read, the
text names it, says it may still be PRIMARY and accepting writes from connections it already has, and
puts first: confirm its role or make sure it is stopped (pod deleted and kept from restarting, or node
stopped and fenced) BEFORE any FORCE_FAILOVER_ALLOW_DATA_LOSS; only then the promotion statements, with
the unread member listed so its LSN is compared too. The member named for promotion is the one with
the highest local `last_hardened_lsn` the operator could read; a preferred target is named only when
it is not behind any readable copy. Following the text must never create two primaries.

The Blocked reasons `NoPrimary`, `OldPrimaryUnobserved`, `TargetBehind` and `PlannedMoveStalled` stay
set until exactly one member is observed PRIMARY; a later reconcile does not clear them. Separately,
`WritesBlocked` reports a primary whose REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT exceeds the
SYNCHRONIZED secondaries it sees (commits wait), with the statement to accept a single copy.

## 13.5 Storage reclaim policy (review point H3)

The instance set patches each member's PersistentVolume to `Retain` when `storage.reclaimPolicy` is
`Retain`, and since SQLOP-5 only after checking that the PV's `claimRef` names this set's PVC (and
matches its UID when set); a PV bound to anything else is reported as needing adoption and left alone.

Setting `Retain` through the StorageClass would let new volumes be `Retain` from creation, which closes
the window between provisioning and the patch. StorageClass `reclaimPolicy` is immutable and
`csi-cinder-high-speed-gen2` is a provider class (its policy is the provider's, normally `Delete`), so
that means a dedicated class, for example `sqlop-cinder-retain` with the same provisioner and parameters
and `reclaimPolicy: Retain`, named in `storage.storageClassName`. With that class the patch becomes a
safety net only; it stays in the code because a volume created from another class, or adopted from
the old operator's PVCs during migration, would otherwise keep `Delete`. Recommendation: create the
dedicated class before the first tier is built (cluster change, owner decision), keep the patch.

## 13.5a Changing the availability group name after bootstrap

The availability group name is pinned when CREATE AVAILABILITY GROUP is first attempted
(`status.bootstrapAvailabilityGroupName`, then `status.availabilityGroupName`); the CRD refuses later
edits of `spec.availabilityGroupName`. If it really must change, the way is to delete the group object
and create a new one: annotate `sqlop.digitaldisruptors.tech/confirm-delete=<group name>`, delete the
SQLDatabaseGroup, then create it again with the new name. The deletion touches only the Kubernetes
object: the availability group, the database on every member, the client Service and EndpointSlice, the
tenant login and its Secrets all stay in place, and no statement runs. Consequently the new object
does not rename anything in SQL Server: with the database still in the old group, its bootstrap is
refused (`InAnotherGroup`) until a person has removed the old group in SQL Server
(`ALTER AVAILABILITY GROUP [old] REMOVE DATABASE`, or `DROP AVAILABILITY GROUP [old]` on every member),
which is an outage decision for the owner. The new object takes over the existing Service,
EndpointSlice and credential Secret only if it has the same name.

## 13.6 Tenant logins (SQLOP-7) onboarding and runbook

Onboarding a tenant to its own login:
1. In the SQL namespace: add `sqlop-login-<group>` to the `resourceNames` of `config/sql-namespace-rbac`
   and apply it.
2. In the tenant namespace: apply `config/tenant-rbac` with the namespace set, the annotation
   `sqlop.digitaldisruptors.tech/login-for: <sql namespace>/<group>`, and the Secret name the group uses.
3. Set `spec.login` on the group; wait for `LoginsReady=True`.
4. Switch the tenant: add the Secret as a second `envFrom` source of the app components (after the
   tenant env Secret). Roll back by removing it. Never apply any of this with pruning.

Rotation: annotate the group `sqlop.digitaldisruptors.tech/rotate-login=<new value>`; wait for the tenant Secret
to change (`LoginsReady` names the new login); roll the tenant's workloads; when every pod reading the
Secret has restarted, set the annotation the `PreviousLoginEnabled` condition shows
(`sqlop.digitaldisruptors.tech/disable-previous-login=<token the operator generated at the switch>`). It is
accepted at the earliest `spec.login.confirmAfterMinutes` (default 15) after the switch, and the old
login is disabled only once no member shows a session of it.

A database user named after the login but bound to another login (`LoginsReady` names both): the
operator never drops a user. Find out whom it belongs to; drop it (`DROP USER`) if nobody needs it, or
give the group another `spec.login.name`.

Credential Secret lost (`LoginsReady` reason `CredentialsMissing`): restore `sqlop-login-<group>` from
the backup of the SQL namespace; the logins then match again and nothing else changes. Only if the
Secret cannot be restored: switch the tenant back to its previous connection (remove the `envFrom`
entry), drop the logins `oms_<..>` and `oms_<..>__b` on every member (`DROP LOGIN`; the database users
stay and are re-mapped by SID later), then the operator generates new credentials, re-maps the
orphaned users and writes a new tenant Secret. If the message shows a login of that name that is not
this tenant's, give the group another `spec.login.name` instead.

`LoginsReady` naming `TRUSTWORTHY` or `DB_CHAINING`: the database was restored with the setting on.
Decide whether anything depends on it; if not, `ALTER DATABASE [db] SET TRUSTWORTHY OFF` (or
`SET DB_CHAINING OFF`) on the primary. The operator never changes it.

## 13.7 Tests on this side of the line

All SQL Server tests of this repository run in local containers or envtest. Nothing in the test suite,
the Makefile or CI reaches a real cluster; the failure-test suite (SQLOP-8) runs on a dedicated test
cluster only (section 10.1).
