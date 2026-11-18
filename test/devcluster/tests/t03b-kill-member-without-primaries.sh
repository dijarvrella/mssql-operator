#!/usr/bin/env bash
# T03b: kill the pod of a member that holds NO primary. Mode E expectation (design 4.1): every
# group keeps REQUIRED 1 satisfied by its other secondary, so no database sees a failed write; the
# member comes back and its replicas rejoin as SECONDARY. The default layout puts two primaries on
# every member, so a member without primaries exists only after moves: with planned moves enabled
# the test first moves member c's primaries to a and b; otherwise it SKIPs.
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T03b "kill a member pod that holds no primary" "$@"
require_load; require_converged
m=$(member_without_primaries)
if [ -z "$m" ]; then
  feature_planned_moves || result_skip "every member holds primaries and planned moves are off (apply the planned-moves overlay for this test)"
  m=c; i=0
  for g in $(groups_with_primary_on c); do
    to=$([ $((i % 2)) = 0 ] && echo a || echo b); i=$((i + 1))
    k -n "$NS_SQL" annotate sqldatabasegroup "$g" "$A_MOVE_PRIMARY_TO=$to" --overwrite >/dev/null
    note "moving $g off c to $to first"
  done
  wait_primary_off() { for _ in $(seq 1 60); do [ -z "$(groups_with_primary_on c)" ] && return 0; sleep 5; done; return 1; }
  wait_primary_off || result_skip "could not move the primaries off c within 5 min: $(groups_json | jq -c .)"
  wait_converged 300 >/dev/null || true
fi
steady
t0=$(now)
k -n "$NS_SQL" delete pod "$(member_pod "$m")" --grace-period=0 --force >/dev/null 2>&1
note "deleted $(member_pod "$m")"
k -n "$NS_SQL" wait --for=condition=Ready --timeout=600s pod/"$(member_pod "$m")" >/dev/null || true
crit_converges "$CONVERGE_SECONDS"
evaluate "$t0" "$(now)" "" "" "$m"
crit_outage "" 0
result_end
