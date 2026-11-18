#!/usr/bin/env bash
# T06 (design 10.3): loss of the node of a member holding primaries.
# Variant "cordon" (default, needs only cluster rights): cordon the node and delete the SQL pod with
#   grace 0; the pod is pinned to that node, so it stays Pending: the member is gone, the node is not.
# Variant "power" (--node-access kind; on a real cluster: the provider's API or console): stop the
#   node itself; for kind that is docker stop of the node container.
# Expectations as T03 (SQLOP-6 for recovery); safety criteria judged now. The node or pod is
# restored after 3 minutes and the tier recovered (tests/restore.sh logic).
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T06 "member node loss" "$@"
variant=cordon; [ "$NODE_ACCESS" = kind ] && variant=power
require_load; require_converged; steady
m=$(member_with_most_primaries); node=$(member_node "$m"); affected=$(groups_with_primary_on "$m" | tr '\n' ' ')
note "variant $variant, member $m on node $node, affected: $affected"
t0=$(now)
if [ "$variant" = power ]; then
  on_exit "node_power $node start || true; k uncordon $node >/dev/null 2>&1 || true"
  node_power "$node" stop
else
  on_exit "k uncordon $node >/dev/null 2>&1 || true"
  k cordon "$node" >/dev/null
  k -n "$NS_SQL" delete pod "$(member_pod "$m")" --grace-period=0 --force >/dev/null 2>&1
fi
sleep 180
t1=$(now)
if [ "$variant" = power ]; then node_power "$node" start; k wait --for=condition=Ready --timeout=300s node/"$node" >/dev/null || true; fi
k uncordon "$node" >/dev/null 2>&1 || true
k -n "$NS_SQL" wait --for=condition=Ready --timeout=600s pod/"$(member_pod "$m")" >/dev/null || true
sleep 30
restore_no_primary
crit_converges "$CONVERGE_SECONDS"
note "member lost from $t0 to $t1"
if feature_unplanned_failover; then
  evaluate "$t0" "$(now)" "$affected" 75
else
  evaluate "$t0" "$(now)" "$affected" ""
  crit_outage "$affected" 100000
  crit "affected databases back within 75 s" SKIP "unplanned failover is SQLOP-6 (not built)"
fi
result_end
