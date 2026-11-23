#!/usr/bin/env bash
# Run the failure tests in the documented order and write the report.
#   test/devcluster/run-tests.sh --kubeconfig <dev-only file> --context <ctx> [--allow-privileged] [--allow-exec-fill]
#       [--node-access kind] [--only "T00 NP01 ..."] [--phase base|planned-moves]
# The order (docs/dev-cluster-testing.md): non-destructive first, then single-member faults, then
# network cuts, then the planned-move set (needs the planned-moves overlay applied by the tester or
# by --phase planned-moves when an operator image is given).
set -euo pipefail
source "$(dirname "$0")/lib/common.sh"
kit_init "$@"
ONLY=""
set -- "${KIT_ARGS[@]+"${KIT_ARGS[@]}"}"
while [ $# -gt 0 ]; do
  case "$1" in
    --only) ONLY="$2"; shift 2 ;;
    *) die "unknown option $1" ;;
  esac
done
export RUN_ID="${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}"
ORDER=(
  "T00 t00-smoke.sh" "NP01 np01-network-policy.sh" "N01 n01-long-names.sh"
  "T02 t02-drain-node.sh" "T03b t03b-kill-member-without-primaries.sh" "T13 t13-operator-cut-from-member.sh"
  "T08 t08-operator-kill.sh" "T11b t11b-split-two-members.sh" "T11 t11-split-member-from-peers.sh"
  "T12 t12-member-cut-from-api.sh" "T16 t16-disk-full.sh" "T03 t03-kill-primary-pod.sh"
  "T06 t06-node-loss.sh" "T20 t20-kill-seeding-target.sh" "T21 t21-rollout.sh"
  "T01 t01-planned-move.sh" "LG01 lg01-tenant-login-after-move.sh" "RG01 rg01-cpu-cap.sh"
)
pass=(--kubeconfig "$KUBECONFIG_FILE" --context "$CONTEXT" --results "$RESULTS_ROOT")
[ "$ALLOW_PRIVILEGED" = 1 ] && pass+=(--allow-privileged)
[ "$ALLOW_EXEC_FILL" = 1 ] && pass+=(--allow-exec-fill)
pass+=(--node-access "$NODE_ACCESS")
[ "$ASSUME_UNPLANNED" = 1 ] && pass+=(--assume-unplanned)
[ "$ALLOW_SHARED_OP_FAULTS" = 1 ] && pass+=(--allow-shared-operator-faults)
[ -n "$KIT_IMAGE" ] && pass+=(--kit-image "$KIT_IMAGE")
for entry in "${ORDER[@]}"; do
  id=${entry%% *}; script=${entry#* }
  if [ -n "$ONLY" ] && [[ " $ONLY " != *" $id "* ]]; then continue; fi
  "$KIT_DIR/tests/$script" "${pass[@]}" || log "$id ended with an error (recorded in its result)"
done
"$KIT_DIR/report.sh" "$RESULTS_ROOT/$RUN_ID"
