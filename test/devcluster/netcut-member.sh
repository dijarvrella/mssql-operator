#!/usr/bin/env bash
# Pod-level network cut of ONE SQL pod for N seconds (SQLOP-18 rehearsal, issue #39). Privileged cut pods
# on the dev cluster were approved by the owner (OQ-07); the first run on oms-dev is a later, separate step. The rules go into the SQL pod's own network namespace,
# through a privileged hostPID helper pod on its node, so the node and every other pod are untouched.
#
#   test/devcluster/netcut-member.sh --kubeconfig <dev-only file> --context <ctx> --allow-privileged \
#       --target <namespace>/<pod> [--ports 5022|all] [--seconds 30] [--yes]
#
#   --ports 5022  (default) only the HADR endpoint: every TCP connection to or from port 5022 of the pod
#                 is dropped, both directions, all peers. Clients (1433) and probes keep working: the
#                 2026-11-18 shape (a replica loses its partners).
#   --ports all   everything except loopback: clients, the operator's probes and the kubelet's probes too.
#                 A liveness probe can restart the SQL container if the cut outlasts its failure window.
#   --target      a pod in namespace sqlop-dev (the kit), sqlop (the new tier) or sql-ag (the old tier;
#                 only on a dev cluster listed in dev-clusters.sha256), e.g. sql-ag/oms-ag-0.
#
# Without --yes it prints what it would do and changes nothing. Refuses unless the preflight passes
# (kit_init) and --allow-privileged is given. How the cut is guaranteed to end: lib/netcut.sh.
set -euo pipefail
# shellcheck source=lib/common.sh
source "$(dirname "$0")/lib/common.sh"
# shellcheck source=lib/netcut.sh
source "$KIT_DIR/lib/netcut.sh"

TARGET="" PORTS=5022 SECONDS_CUT=30
kit_init "$@"
set -- "${KIT_ARGS[@]+"${KIT_ARGS[@]}"}"
while [ $# -gt 0 ]; do
  case "$1" in
    --target) TARGET="${2:-}"; shift 2 ;;
    --ports) PORTS="${2:-}"; shift 2 ;;
    --seconds) SECONDS_CUT="${2:-}"; shift 2 ;;
    *) die "unknown option $1" ;;
  esac
done
netcut_require "$SECONDS_CUT"
[[ "$TARGET" =~ ^[a-z0-9-]+/[a-z0-9.-]+$ ]] || die "--target must be <namespace>/<pod>"
tns=${TARGET%/*} tpod=${TARGET#*/}
case " $NETCUT_POD_NAMESPACES " in *" $tns "*) ;; *) die "--target namespace $tns is not one of: $NETCUT_POD_NAMESPACES" ;; esac
if [ "$tns" = sql-ag ] && [ "${KIT_PREFLIGHT_KNOWN_DEV:-0}" != 1 ]; then
  die "a cut on sql-ag needs a dev cluster listed in dev-clusters.sha256"
fi
case "$PORTS" in
  5022) rules=$'IN -p tcp --dport 5022 -j DROP\nIN -p tcp --sport 5022 -j DROP\nOUT -p tcp --dport 5022 -j DROP\nOUT -p tcp --sport 5022 -j DROP' ;;
  all) rules=$'IN ! -i lo -j DROP\nOUT ! -o lo -j DROP' ;;
  *) die "--ports must be 5022 or all" ;;
esac

phase=$(k -n "$tns" get pod "$tpod" -o jsonpath='{.status.phase}' 2>/dev/null || true)
[ "$phase" = Running ] || die "pod $TARGET is not Running (phase '${phase:-absent}')"
node=$(k -n "$tns" get pod "$tpod" -o jsonpath='{.spec.nodeName}')
uid=$(k -n "$tns" get pod "$tpod" -o jsonpath='{.metadata.uid}')
[ "$(k -n "$tns" get pod "$tpod" -o jsonpath='{.spec.hostNetwork}')" != true ] || die "pod $TARGET uses the host network: a pod cut would cut the node"
k -n "$tns" get pod "$tpod" -o json | jq -e '[.spec.containers[].image] | any(test("mssql"))' >/dev/null ||
  die "pod $TARGET runs no SQL Server image"

log "plan: cut $TARGET (node $node, ports $PORTS) for ${SECONDS_CUT}s; rules in the pod's network namespace:"
printf '%s\n' "$rules" | sed 's/^/  /' >&2
if [ "$ASSUME_YES" != 1 ]; then log "DRY RUN: nothing changed (add --yes to cut)"; exit 0; fi

name="netcut-m-$(printf '%s' "$tpod" | tr -c 'a-z0-9-' '-' | cut -c1-30 | sed 's/-*$//')-$(epoch)"
netcut_run "$name" "$node" netns "$SECONDS_CUT" "$rules" "$uid" sqlservr "$TARGET"
