#!/usr/bin/env bash
# Remove everything the kit created, and only that, including the SQL data volumes.
#   test/devcluster/teardown.sh --kubeconfig <file> --context <ctx>                 dry run (default)
#   test/devcluster/teardown.sh --kubeconfig <file> --context <ctx> --yes-delete --confirm-context <ctx>
#     (the context name typed a second time must match --context exactly)
#   add --unlabel-nodes to also remove the member labels and the dev taint from the nodes
#
# Before anything changes, every kit namespace that exists must carry the kit label
# (app.kubernetes.io/part-of=sqlop-devkit); one that does not stops the teardown with nothing changed.
# Every delete and patch is selected by the kit label AND the kit namespace (namespaced objects) or by
# the kit label AND the name prefix sqlop-dev- (cluster-scoped objects), never by a name alone.
# Order:
#  1. groups and the set (kit label, sqlop-dev) are deleted WITH the confirmation annotation while the
#     operator still runs (their finalizers need it); this touches nothing in SQL Server
#  2. the kit's operator (kit label, sqlop-dev-system) is scaled to 0, so it cannot set the volumes
#     back to Retain
#  3. the member volumes (bound to claims in sqlop-dev that carry the set's label) are set to Delete
#  4. the kit namespaces are deleted: claims go, and with reclaim Delete the volumes go too
#  5. cluster-scoped kit objects: ClusterRoles and ClusterRoleBindings named sqlop-dev-* with the kit
#     label; the CRDs (kit label) only when no object of their kinds exists anywhere and no other
#     operator Deployment exists anywhere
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

# 0. Ownership check first: nothing changes unless every existing kit namespace is the kit's.
present=()
for ns in "${KIT_NAMESPACES[@]}"; do
  k get ns "$ns" >/dev/null 2>&1 || continue
  lbl=$(k get ns "$ns" -o jsonpath="{.metadata.labels.app\.kubernetes\.io/part-of}")
  [ "$lbl" = "$KIT_LABEL_VAL" ] || die "namespace $ns exists but does not carry $KIT_SELECTOR: not created by the kit; nothing was changed"
  present+=("$ns")
done
log "kit namespaces present: ${present[*]:-none}"
has_ns() { local n; for n in "${present[@]+"${present[@]}"}"; do [ "$n" = "$1" ] && return 0; done; return 1; }
has_crd() { k get crd "$1" >/dev/null 2>&1; }

# 1. groups, then the set, by kit label in the SQL namespace
if has_ns "$NS_SQL" && has_crd "$CRD_GROUPS"; then
  for g in $(k -n "$NS_SQL" get sqldatabasegroups -l "$KIT_SELECTOR" -o name); do
    act k -n "$NS_SQL" annotate "$g" "$A_CONFIRM_DELETE=${g#*/}" --overwrite
    act k -n "$NS_SQL" delete "$g" --wait=false
  done
  if [ "$ASSUME_YES" = 1 ]; then
    for _ in $(seq 1 36); do [ -z "$(k -n "$NS_SQL" get sqldatabasegroups -l "$KIT_SELECTOR" -o name)" ] && break; sleep 5; done
    left=$(k -n "$NS_SQL" get sqldatabasegroups -l "$KIT_SELECTOR" -o name)
    [ -z "$left" ] || die "groups still present (finalizer not released; is the operator running?): $left"
  fi
fi
if has_ns "$NS_SQL" && has_crd "$CRD_SETS"; then
  for s in $(k -n "$NS_SQL" get sqlinstancesets -l "$KIT_SELECTOR" -o name); do
    act k -n "$NS_SQL" annotate "$s" "$A_CONFIRM_DELETE=${s#*/}" --overwrite
    act k -n "$NS_SQL" delete "$s" --wait=false
  done
  if [ "$ASSUME_YES" = 1 ]; then
    for _ in $(seq 1 36); do [ -z "$(k -n "$NS_SQL" get sqlinstancesets -l "$KIT_SELECTOR" -o name)" ] && break; sleep 5; done
    [ -z "$(k -n "$NS_SQL" get sqlinstancesets -l "$KIT_SELECTOR" -o name)" ] || die "the SQLInstanceSet is still present (finalizer)"
  fi
fi

# 2. the kit's operator, by kit label in the kit's own operator namespace. An existing operator the kit
#    only used (install record operatorNamespace, e.g. sqlop-system) is never scaled or changed.
if has_ns "$NS_OP_KIT"; then
  for d in $(k -n "$NS_OP_KIT" get deploy -l "$KIT_SELECTOR" -o name); do
    act k -n "$NS_OP_KIT" scale "$d" --replicas=0
  done
  [ "$ASSUME_YES" = 1 ] && { k -n "$NS_OP_KIT" wait --for=delete pod -l control-plane=controller-manager --timeout=120s >/dev/null 2>&1 || true; }
fi
[ "$NS_OP" = "$NS_OP_KIT" ] || log "the kit used the existing operator in $NS_OP: left running and unchanged"

# 3. member volumes: bound to a claim in the kit's SQL namespace that carries the set's label
pvs=""
if has_ns "$NS_SQL"; then
  claims=$(k -n "$NS_SQL" get pvc -l "$L_INSTANCE_SET=$SET" -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
  pvs=$(k get pv -o json | jq -r --arg ns "$NS_SQL" --arg c "$claims" \
    '($c | split("\n") | map(select(length > 0))) as $cl | .items[] | select(.spec.claimRef.namespace == $ns and (.spec.claimRef.name as $n | $cl | index($n))) | .metadata.name')
  for pv in $pvs; do
    act k patch pv "$pv" -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}'
  done
fi

# 4. the kit namespaces (each checked above)
for ns in "${present[@]+"${present[@]}"}"; do act k delete ns "$ns" --wait=false; done
if [ "$ASSUME_YES" = 1 ]; then
  for ns in "${present[@]+"${present[@]}"}"; do k wait --for=delete ns/"$ns" --timeout=600s >/dev/null 2>&1 || true; done
  for pv in $pvs; do k wait --for=delete pv/"$pv" --timeout=300s >/dev/null 2>&1 || log "volume $pv still present: check it in the provider"; done
fi

# 5. cluster-scoped: name prefix sqlop-dev- AND kit label
for kind in clusterrolebinding clusterrole; do
  for o in $(k get "$kind" -l "$KIT_SELECTOR" -o name); do
    case "${o#*/}" in sqlop-dev-*) act k delete "$o" ;; *) log "KEEP $o: kit label but not the sqlop-dev- prefix" ;; esac
  done
done
# CRDs: checked before each delete, and listed:
#  - no object of the CRD's kind in any namespace;
#  - no Deployment of the operator (label app.kubernetes.io/name=mssql-operator) in any namespace, and
#    no other Deployment whose image is an mssql-operator image.
others=$(k get deploy -A -o json | jq -r '.items[] | select((.metadata.labels["app.kubernetes.io/name"] == "mssql-operator")
  or ([.spec.template.spec.containers[].image] | any(test("mssql-operator")))) | select(.spec.replicas != 0) | "\(.metadata.namespace)/\(.metadata.name)"')
for crd in $(k get crd -l "$KIT_SELECTOR" -o name); do
  plural=${crd#*/}
  n=$(k get "$plural" -A -o name 2>/dev/null | wc -l | tr -d ' ')
  if [ "$n" != 0 ]; then log "KEEP $crd: $n objects of it still exist"; continue; fi
  if [ -n "$others" ]; then log "KEEP $crd: operator Deployments still running: $(echo "$others" | tr '\n' ' ')"; continue; fi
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
