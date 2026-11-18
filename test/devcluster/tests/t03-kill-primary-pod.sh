#!/usr/bin/env bash
# T03 (design 10.3): kill the pod (grace 0) of the member that holds the most primaries, under load.
# With unplanned failover (SQLOP-6): each affected database back within 75 s on another member,
# others untouched. Before SQLOP-6 (today): nothing is promoted automatically; the design (13.4)
# expects the restarted member to come back RESOLVING and its groups to go Blocked NoPrimary with the
# address withdrawn. The safety criteria (no two primaries, no lost acknowledged write, other
# databases untouched) are judged either way; recovery is SKIP until SQLOP-6, and the test then
# runs the manual recovery (tests/restore.sh) so the next test starts healthy.
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T03 "kill the primary-holding member pod (grace 0) under load" "$@"
require_load; require_converged; steady
m=$(member_with_most_primaries); affected=$(groups_with_primary_on "$m" | tr '\n' ' ')
note "victim member $m ($(member_pod "$m") on $(member_node "$m")); its primaries: $affected"
t0=$(now)
k -n "$NS_SQL" delete pod "$(member_pod "$m")" --grace-period=0 --force >/dev/null 2>&1
if feature_unplanned_failover; then
  crit_converges "$CONVERGE_SECONDS"; t1=$(now)
  evaluate "$t0" "$t1" "$affected" 75 "$m"
else
  note "SQLOP-6 (unplanned failover, fencing) is not built: checking the documented interim behaviour"
  k -n "$NS_SQL" wait --for=condition=Ready --timeout=600s pod/"$(member_pod "$m")" >/dev/null || true
  sleep 60
  gj=$(groups_json)
  printf '%s\n' "$gj" > "$RES_DIR/groups-after-restart.json"
  unexpected=$(jq -r --arg a " $affected " '[.[] | select(.name as $n | $a | contains(" " + $n + " ")) |
    select((.blocked == "NoPrimary" and (.endpoint // "") == "") or (.phase == "Healthy") | not) | "\(.name): \(.phase)/\(.blocked)/endpoint=\(.endpoint)"] | join("; ")' <<<"$gj")
  [ -z "$unexpected" ] && crit "affected groups Blocked NoPrimary with the address withdrawn, or recovered (13.4)" PASS "$(jq -c '[.[] | {name, phase, blocked, primary}]' <<<"$gj")" ||
    crit "affected groups Blocked NoPrimary with the address withdrawn, or recovered (13.4)" FAIL "$unexpected"
  # The writes are checked after the manual recovery: before it the client address is withdrawn and
  # nothing can be read through it.
  restore_no_primary
  crit_converges "$CONVERGE_SECONDS"
  evaluate "$t0" "$(now)" "$affected" "" "$m"
  crit_outage "$affected" 100000   # records the outage; only "others not interrupted" can fail here
  crit "affected databases back within 75 s" SKIP "unplanned failover is SQLOP-6 (not built)"
fi
result_end
