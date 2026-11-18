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

## 13.3 Storage reclaim policy (review point H3)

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

## 13.4 Tests on this side of the line

All SQL Server tests of this repository run in local containers or envtest. Nothing in the test suite,
the Makefile or CI reaches a real cluster; the failure-test suite (SQLOP-8) runs on a dedicated test
cluster only (section 10.1).
