#!/usr/bin/env bash
# T02 (design 10.3 and 4.3) as far as main supports it: draining a member's node under load.
# The PodDisruptionBudget (maxUnavailable 0) must refuse the eviction of the SQL pod; the operator's
# own drain (spec.members[].drain, primaries moved first) is SQLOP-6. Pass: the SQL pod is not
# evicted, no database is interrupted, the node is uncordoned at the end.
# Only the SQL pod is targeted (--pod-selector): no other workload on the node is evicted.
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T02 "drain a member node: PDB holds, nothing interrupted" "$@"
require_load; require_converged; steady
m=$(member_with_most_primaries); node=$(member_node "$m"); uid=$(k -n "$NS_SQL" get pod "$(member_pod "$m")" -o jsonpath='{.metadata.uid}')
[ "$(k get node "$node" -o jsonpath='{.spec.unschedulable}')" = true ] && result_skip "node $node is already cordoned by someone else; the kit leaves it alone"
t0=$(now)
state_put "cordon.$node" "$(now)"   # drain cordons the node: record it as the kit cordon
on_exit "kit_uncordon $node"
out=$(k drain "$node" --pod-selector="$L_ROLE=sql" --ignore-daemonsets --delete-emptydir-data --timeout=90s 2>&1 || true)
printf '%s\n' "$out" > "$RES_DIR/drain.txt"
kit_uncordon "$node"
uid2=$(k -n "$NS_SQL" get pod "$(member_pod "$m")" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
if [ "$uid" = "$uid2" ]; then crit "PDB refuses evicting the SQL pod" PASS "$(grep -m1 -i 'disruption budget' <<<"$out" || echo 'drain timed out without eviction')"
else crit "PDB refuses evicting the SQL pod" FAIL "the pod was replaced"; fi
crit "operator drain moves primaries first (spec.members[].drain)" SKIP "SQLOP-6"
evaluate "$t0" "$(now)" "" ""
crit_outage "" 0
result_end
