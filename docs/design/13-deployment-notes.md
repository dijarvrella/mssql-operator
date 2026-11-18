# 13. Deployment notes

Rules for the first and every later apply of the operator's manifests to a cluster. None of this is
automated; the person applying checks it.

## 13.1 Before the first apply to any cluster

1. **Confirm that no objects of the legacy kinds exist under `sqlop.squiderp.net`.** The inherited kinds
   (`SQLServerInstance`, `SQLServerAvailabilityGroup`) were renamed into this API group in SQLOP-3 and
   are no longer installed by default (SQLOP-5 PR A, `config/legacy`). If a cluster already has these
   CRDs or objects (from a test install of an earlier build), applying the default installer neither
   manages nor removes them, but someone could later enable the legacy controllers against them. Check:

   ```
   kubectl --context <ctx> get crd -o name | grep sqlop.squiderp.net
   kubectl --context <ctx> get sqlserverinstances.sqlop.squiderp.net,sqlserveravailabilitygroups.sqlop.squiderp.net -A
   ```

   Expected: only `sqlinstancesets` and `sqldatabasegroups` CRDs (or none), and the second command
   reports that the resource types do not exist. Anything else: stop and ask; do not delete those
   objects as part of the install.
2. Confirm that the objects of the operator running today (the existing availability group and its
   pods) are in a different API group than `sqlop.squiderp.net` and carry neither label
   `sqlop.squiderp.net/instance-set` nor `sqlop.squiderp.net/group`; the new operator's caches select by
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

## 13.4 Until SQLOP-6: what a person sees and does

The group controller does no unplanned failover. The client address is withdrawn only on positive
evidence (section 2.3); a recorded primary that cannot be read keeps its address and shows
`PrimaryUnobserved` (since when). States in which nobody is primary, what the group shows, and what a
person does (every Blocked message names the statements, including the `external_cluster` session
context):

| State | Group shows | Address | Cleared when |
|---|---|---|---|
| Recorded primary answers but is not PRIMARY (RESOLVING after a restart, someone ran OFFLINE) and no other member is PRIMARY | Blocked `NoPrimary` with the manual recovery statements (pick the member with the highest last hardened LSN, FORCE_FAILOVER there, SET ROLE = SECONDARY and RESUME elsewhere) | withdrawn | exactly one member is PRIMARY |
| Planned move: OFFLINE sent, old primary can no longer be read (60 s from the step start) | Blocked `OldPrimaryUnobserved`; nothing promoted (its LSN is unknown) | withdrawn | the old primary answers (the move resumes from the observed roles) or a person promotes a member |
| Planned move: after OFFLINE the target is behind the old primary or another candidate copy (local last hardened LSNs), or one of them cannot be compared, for 60 s | Blocked `TargetBehind` with the LSNs read and the manual statements | withdrawn | exactly one member is PRIMARY |
| Planned move: FORCE_FAILOVER sent, target not PRIMARY after 60 s | Blocked `PlannedMoveStalled` naming the target's manual statements; nothing is resent | withdrawn | the target (move completes) or another member (move ends) is PRIMARY |
| Group bootstrapped but no member reports it while all answer | Blocked `GroupMissing`; never re-created | withdrawn | a person restores the group |
| Recorded primary cannot be read and another member reports PRIMARY | Blocked `PrimaryClaimedElsewhere` (possible split) | withdrawn | the recorded primary answers as not PRIMARY, or a person decides |
| Recorded primary cannot be read, nobody else PRIMARY | Pending, `PrimaryUnobserved` (since when); no statement runs | **kept** (clients fail fast against a dead primary) | the primary answers |
| Two members report PRIMARY | Blocked `TwoPrimaries` | withdrawn | one remains |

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

## 13.6 Tests on this side of the line

All SQL Server tests of this repository run in local containers or envtest. Nothing in the test suite,
the Makefile or CI reaches a real cluster; the failure-test suite (SQLOP-8) runs on a dedicated test
cluster only (section 10.1).
