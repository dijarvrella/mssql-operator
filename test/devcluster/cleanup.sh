#!/usr/bin/env bash
# Undo what a killed test may have left behind, using the kit's own records (ConfigMap
# sqlop-devkit-state) and the kit label only. Dry run unless --yes.
#   test/devcluster/cleanup.sh --kubeconfig <file> --context <ctx> [--yes]
#
#  - privileged helper pods (label sqlop-devkit/component=netcut in sqlop-dev-chaos): deleted
#    (they also end on their own after 15 minutes)
#  - network cuts (cut.<pod>): an iptables cut lives in the pod's network namespace until the pod
#    restarts. Restoring it means RESTARTING THAT SQL POD: the instance restarts and the databases
#    whose primary it holds are interrupted (before SQLOP-6 they need tests/restore.sh afterwards).
#    A record whose pod already has another UID is just removed.
#  - fill files (fill.<pod>): reported; removed with --yes
#  - cordons the KIT made (cordon.<node>): reported; uncordoned with --yes. A cordon the kit did not
#    make is only reported.
set -euo pipefail
# shellcheck source=lib/common.sh
source "$(dirname "$0")/lib/common.sh"
kit_init "$@"
[ "${#KIT_ARGS[@]}" = 0 ] || die "unknown option ${KIT_ARGS[0]}"
act() { if [ "$ASSUME_YES" = 1 ]; then log "RUN: $*"; "$@"; else log "WOULD: $*"; fi; }
[ "$ASSUME_YES" = 1 ] || log "DRY RUN (add --yes to act)"

if k get ns "$NS_CHAOS" >/dev/null 2>&1; then
  for p in $(k -n "$NS_CHAOS" get pods -l "$KIT_SELECTOR,sqlop-devkit/component=netcut" -o name); do
    act k -n "$NS_CHAOS" delete "$p" --wait=false
  done
fi
k get ns "$NS_SQL" >/dev/null 2>&1 || { log "no kit SQL namespace: nothing recorded"; exit 0; }

for key in $(state_keys cut.); do
  pod=${key#cut.}; uid=$(state_get "$key")
  cur=$(k -n "$NS_SQL" get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
  if [ "$cur" != "$uid" ]; then
    log "cut record for $pod: the pod was replaced since; the cut is gone"
    act state_del "$key"
  else
    log "cut may remain on $pod: restoring it RESTARTS this SQL pod (its primaries are interrupted)"
    act k -n "$NS_SQL" delete pod "$pod" --wait=false
    act state_del "$key"
  fi
done

for key in $(state_keys fill.); do
  pod=${key#fill.}
  if k -n "$NS_SQL" exec "$pod" -c mssql -- test -e /var/opt/mssql/kit-fill 2>/dev/null; then
    log "fill file present on $pod ($(k -n "$NS_SQL" exec "$pod" -c mssql -- df -h /var/opt/mssql | tail -1))"
    act k -n "$NS_SQL" exec "$pod" -c mssql -- rm -f /var/opt/mssql/kit-fill
  else
    log "fill record for $pod: no file"
  fi
  act state_del "$key"
done

for key in $(state_keys cordon.); do
  node=${key#cordon.}
  log "node $node was cordoned by the kit"
  act kit_uncordon "$node"
done
for node in $(k get nodes -o json | jq -r '.items[] | select(.spec.unschedulable == true) | .metadata.name'); do
  [ -n "$(state_get "cordon.$node")" ] || log "node $node is cordoned, NOT by the kit: left alone"
done
log "cleanup $([ "$ASSUME_YES" = 1 ] && echo 'done' || echo 'dry run done')"
