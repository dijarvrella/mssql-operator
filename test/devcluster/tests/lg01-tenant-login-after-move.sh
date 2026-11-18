#!/usr/bin/env bash
# LG01: a tenant login keeps working when its database's primary changes. kit-alpha's load generator
# writes as the tenant login (Secret oms-sql-login in sqlop-dev-tenant-a). The primary is moved
# a -> b and back with the planned move (the only role change main can do); the tenant must get
# writes acknowledged again within 15 s and see no login failure (18456) after the move.
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init LG01 "tenant login survives a primary change" "$@"
feature_planned_moves || result_skip "needs a role change: planned moves are off (apply the planned-moves overlay); unplanned failover is SQLOP-6"
require_load; require_converged; steady
g=kit-alpha; from=$(groups_json | jq -r '.[] | select(.name == "kit-alpha") | .primary'); to=b; [ "$from" = b ] && to=a
t0=$(now)
for target in "$to" "$from"; do
  k -n "$NS_SQL" annotate sqldatabasegroup "$g" "$A_MOVE_PRIMARY_TO=$target" --overwrite >/dev/null
  for _ in $(seq 1 120); do [ "$(groups_json | jq -r '.[] | select(.name == "kit-alpha") | "\(.primary)/\(.phase)"')" = "$target/Healthy" ] && break; sleep 1; done
  note "kit-alpha primary now $(groups_json | jq -r '.[] | select(.name == "kit-alpha") | .primary')"
  sleep 15
done
evaluate "$t0" "$(now)" "$g" 15
crit_all_synchronized "$g"
lf=$(jq -r '.[] | select(.name == "kit-alpha") | .loginFailures' "$RES_DIR/check.json")
[ "${lf:-0}" = 0 ] && crit "no login failure for the tenant login" PASS "" || crit "no login failure for the tenant login" FAIL "$lf login failures in the ledger"
crit_converges "$CONVERGE_SECONDS"
result_end
