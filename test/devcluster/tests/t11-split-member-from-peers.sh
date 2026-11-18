#!/usr/bin/env bash
# T11 (design 10.3): member a cut from b and c on the HADR endpoint (5022, both directions) while it
# still reaches the API and the operator still reaches it. Needs --allow-privileged (iptables in
# member a's network namespace: a NetworkPolicy cannot take away the operator's peer allow, and
# Calico keeps the established replication connections).
# With SQLOP-6: a's primaries move, no two primaries. Today: nothing moves; with REQUIRED 1 and both
# secondaries disconnected, commits on a's primaries wait/fail: the expected outage lasts as long as
# the cut (60 s), databases elsewhere keep a synchronized secondary... except that their replica ON
# a is also cut: they still have the third member, so they must not be interrupted.
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T11 "network split: member a from b and c (5022)" "$@"
require_privileged; require_load; require_converged; steady
pa=$(member_pod a); ipb=$(member_ip b); ipc=$(member_ip c)
affected=$(groups_with_primary_on a | tr '\n' ' ')
t0=$(now)
on_exit "netcut_clear $NS_SQL $pa sqlservr"
netcut_add "$NS_SQL" "$pa" sqlservr \
  "KITIN -s $ipb -p tcp --dport 5022 -j DROP" "KITIN -s $ipb -p tcp --sport 5022 -j DROP" \
  "KITIN -s $ipc -p tcp --dport 5022 -j DROP" "KITIN -s $ipc -p tcp --sport 5022 -j DROP" \
  "KITOUT -d $ipb -p tcp --dport 5022 -j DROP" "KITOUT -d $ipb -p tcp --sport 5022 -j DROP" \
  "KITOUT -d $ipc -p tcp --dport 5022 -j DROP" "KITOUT -d $ipc -p tcp --sport 5022 -j DROP"
sleep "${CUT_SECONDS:-60}"
netcut_clear "$NS_SQL" "$pa" sqlservr
t1=$(now)
crit_converges "$CONVERGE_SECONDS"
if feature_unplanned_failover; then
  evaluate "$t0" "$(now)" "$affected" 75
else
  evaluate "$t0" "$(now)" "$affected" ""
  crit_outage "$affected" $(( ${CUT_SECONDS:-60} + 30 ))
  crit "a's primaries moved within 75 s" SKIP "unplanned failover is SQLOP-6"
fi
note "cut from $t0 to $t1"
result_end
