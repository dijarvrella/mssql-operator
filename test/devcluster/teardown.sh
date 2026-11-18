#!/usr/bin/env bash
# Remove everything the kit created, and only that, including the SQL data volumes.
#   test/devcluster/teardown.sh --context <ctx>                                  dry run (default)
#   test/devcluster/teardown.sh --context <ctx> --yes-delete --confirm-context <ctx>   removes it
#     (the context name typed a second time must match --context exactly)
#   add --unlabel-nodes to also remove the member labels and the dev taint from the nodes
#
# Order matters:
#  1. groups and the set are deleted WITH the confirmation annotation while the operator still runs
#     (their finalizers need it); this deletes only the Kubernetes objects, nothing in SQL Server
#  2. the operator is scaled to 0, so it cannot set the volumes back to Retain
#  3. the member volumes (which the operator set to Retain) are set to Delete
#  4. the kit namespaces are deleted: claims go, and with reclaim Delete the volumes go too
#  5. cluster-scoped kit objects (label app.kubernetes.io/part-of=sqlop-devkit): ClusterRoles,
#     ClusterRoleBindings and the CRDs, the CRDs only when no object of their kinds is left anywhere
set -euo pipefail
# shellcheck source=lib/common.sh
source "$(dirname "$0")/lib/common.sh"
UNLABEL=0 YES_DELETE=0 CONFIRM_CONTEXT=""
kit_init "$@"
[ "$ASSUME_YES" = 0 ] || die "teardown does not take --yes: use --yes-delete --confirm-context <the same context>"
set -- "${KIT_ARGS[@]+"${KIT_ARGS[@]}"}"
while [ $# -gt 0 ]; do
  case "$1" in
    --unlabel-nodes) UNLABEL=1; shift ;;
    --yes-delete) YES_DELETE=1; shift ;;
    --confirm-context) CONFIRM_CONTEXT="${2:-}"; shift 2 ;;
    *) die "unknown option $1" ;;
  esac
done
if [ "$YES_DELETE" = 1 ]; then
  [ "$CONFIRM_CONTEXT" = "$CONTEXT" ] || die "--yes-delete needs --confirm-context with the same context name as --context ('$CONTEXT')"
  ASSUME_YES=1
fi
act() { if [ "$ASSUME_YES" = 1 ]; then log "RUN: $*"; "$@"; else log "WOULD: $*"; fi; }
[ "$ASSUME_YES" = 1 ] || log "DRY RUN (add --yes-delete --confirm-context $CONTEXT to act)"

has_crd() { k get crd "$1" >/dev/null 2>&1; }

if has_crd "$CRD_GROUPS"; then
  for g in $(k -n "$NS_SQL" get sqldatabasegroups -o name 2>/dev/null); do
    n=${g#*/}
    act k -n "$NS_SQL" annotate "$g" "$A_CONFIRM_DELETE=$n" --overwrite
    act k -n "$NS_SQL" delete "$g" --wait=false
  done
  if [ "$ASSUME_YES" = 1 ]; then
    for _ in $(seq 1 36); do [ -z "$(k -n "$NS_SQL" get sqldatabasegroups -o name 2>/dev/null)" ] && break; sleep 5; done
    left=$(k -n "$NS_SQL" get sqldatabasegroups -o name 2>/dev/null || true)
    [ -z "$left" ] || die "groups still present (finalizer not released; is the operator running?): $left"
  fi
fi
if has_crd "$CRD_SETS" && k -n "$NS_SQL" get sqlinstanceset "$SET" >/dev/null 2>&1; then
  act k -n "$NS_SQL" annotate sqlinstanceset "$SET" "$A_CONFIRM_DELETE=$SET" --overwrite
  act k -n "$NS_SQL" delete sqlinstanceset "$SET" --wait=false
  if [ "$ASSUME_YES" = 1 ]; then
    for _ in $(seq 1 36); do k -n "$NS_SQL" get sqlinstanceset "$SET" >/dev/null 2>&1 || break; sleep 5; done
    ! k -n "$NS_SQL" get sqlinstanceset "$SET" >/dev/null 2>&1 || die "the SQLInstanceSet is still present (finalizer)"
  fi
fi

if k -n "$NS_OP" get deploy mssql-operator-controller-manager >/dev/null 2>&1; then
  act k -n "$NS_OP" scale deploy mssql-operator-controller-manager --replicas=0
  [ "$ASSUME_YES" = 1 ] && k -n "$NS_OP" wait --for=delete pod -l control-plane=controller-manager --timeout=120s >/dev/null 2>&1 || true
fi

pvs=$(k get pv -o json | jq -r --arg ns "$NS_SQL" '.items[] | select(.spec.claimRef.namespace == $ns) | .metadata.name')
for pv in $pvs; do
  act k patch pv "$pv" -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}'
done

for ns in "${KIT_NAMESPACES[@]}"; do
  if k get ns "$ns" >/dev/null 2>&1; then
    lbl=$(k get ns "$ns" -o jsonpath="{.metadata.labels.app\.kubernetes\.io/part-of}")
    if [ "$lbl" != "$KIT_LABEL_VAL" ]; then log "SKIP namespace $ns: it does not carry $KIT_SELECTOR"; continue; fi
    act k delete ns "$ns" --wait=false
  fi
done
if [ "$ASSUME_YES" = 1 ]; then
  for ns in "${KIT_NAMESPACES[@]}"; do k wait --for=delete ns/"$ns" --timeout=600s >/dev/null 2>&1 || true; done
  for pv in $pvs; do k wait --for=delete pv/"$pv" --timeout=300s >/dev/null 2>&1 || log "volume $pv still present: check it in the provider"; done
fi

for kind in clusterrolebinding clusterrole; do
  for o in $(k get "$kind" -l "$KIT_SELECTOR" -o name); do act k delete "$o"; done
done
for crd in $(k get crd -l "$KIT_SELECTOR" -o name); do
  plural=${crd#*/}
  n=$(k get "$plural" -A -o name 2>/dev/null | wc -l | tr -d ' ')
  if [ "$n" != 0 ]; then log "KEEP $crd: $n objects of it still exist"; continue; fi
  act k delete "$crd"
done

for node in $(k get nodes -l "$L_MEMBER" -o name); do
  if [ "$UNLABEL" = 1 ]; then
    act k label "$node" "$L_MEMBER-"
    act k taint "$node" "$API_GROUP/dev-" || true
  else
    log "node $node keeps its label $L_MEMBER (add --unlabel-nodes to remove it and the dev taint)"
  fi
done
log "teardown $([ "$ASSUME_YES" = 1 ] && echo 'done' || echo 'dry run done')"
