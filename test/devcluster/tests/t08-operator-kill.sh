#!/usr/bin/env bash
# T08 (design 10.3), as far as main supports it: kill the operator leader in the middle of an
# operation. The operation is the bootstrap of an extra group (kit-golf: database seeded, group
# applied, leader killed when the group shows a transition or within 3 s). With planned moves on,
# a second round kills the leader during a planned move of kit-echo. The fault-point mechanism
# SQLOP_FAULT_AT=<step> of the design does not exist yet (listed in the doc): the kill lands at a
# random step. Pass: the new leader finishes (group Healthy), criteria 1-2 hold, others untouched.
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T08 "kill the operator leader mid-operation" "$@"
require_own_operator
require_load; require_converged; require_kit_image
leader() { k -n "$NS_OP" get lease mssql-operator.$API_GROUP -o jsonpath='{.spec.holderIdentity}' 2>/dev/null | cut -d_ -f1; }
lease=$(k -n "$NS_OP" get lease -o name | head -5 | tr '\n' ' ')
note "leases in $NS_OP: $lease"
steady
t0=$(now)
# extra database on member a, then its group
k -n "$NS_SQL" delete job kit-seed-golf --ignore-not-found >/dev/null
seed_job_yaml a "${SEED_MB_EXTRA:-50}" KIT_Golf | sed 's/name: kit-seed-a/name: kit-seed-golf/' | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
k -n "$NS_SQL" wait --for=condition=Complete --timeout=900s job/kit-seed-golf >/dev/null
cat <<EOG | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
apiVersion: $API_VERSION
kind: SQLDatabaseGroup
metadata: {name: kit-golf, namespace: $NS_SQL, labels: {$KIT_LABEL_KEY: $KIT_LABEL_VAL}}
spec: {instanceSet: $SET, databaseName: KIT_Golf, placement: {preferredPrimary: a}, resync: {automaticRejoin: false}}
EOG
for _ in $(seq 1 30); do
  [ -n "$(k -n "$NS_SQL" get sqldatabasegroup kit-golf -o jsonpath='{.status.transition.kind}' 2>/dev/null)" ] && break
  sleep 0.2
done
step=$(k -n "$NS_SQL" get sqldatabasegroup kit-golf -o jsonpath='{.status.transition.kind}/{.status.transition.step}/{.status.phase}' 2>/dev/null || true)
pod=$(leader); [ -n "$pod" ] || pod=$(k -n "$NS_OP" get pod -l control-plane=controller-manager -o name | head -1 | cut -d/ -f2)
note "killing leader $pod during kit-golf at $step"
k -n "$NS_OP" delete pod "$pod" --grace-period=0 --force >/dev/null 2>&1
ok=0
for _ in $(seq 1 120); do
  [ "$(k -n "$NS_SQL" get sqldatabasegroup kit-golf -o jsonpath='{.status.phase}')" = Healthy ] && { ok=1; break; }
  sleep 5
done
[ "$ok" = 1 ] && crit "new leader finishes the bootstrap (kit-golf Healthy)" PASS "killed at $step; new leader $(leader)" ||
  crit "new leader finishes the bootstrap (kit-golf Healthy)" FAIL "kit-golf: $(k -n "$NS_SQL" get sqldatabasegroup kit-golf -o jsonpath='{.status.phase} {.status.conditions}')"
if feature_planned_moves; then
  wait_converged 300 >/dev/null || true
  k -n "$NS_SQL" annotate sqldatabasegroup kit-echo "$A_MOVE_PRIMARY_TO=a" --overwrite >/dev/null
  sleep 1; pod=$(leader); note "killing leader $pod during the planned move of kit-echo to a"
  k -n "$NS_OP" delete pod "$pod" --grace-period=0 --force >/dev/null 2>&1
  for _ in $(seq 1 60); do [ "$(groups_json | jq -r '.[] | select(.name == "kit-echo") | .primary')" = a ] && break; sleep 5; done
  p=$(groups_json | jq -r '.[] | select(.name == "kit-echo") | "\(.primary) \(.phase) \(.blocked)"')
  [[ "$p" == "a Healthy null" ]] && crit "move survives a leader kill" PASS "$p" || crit "move survives a leader kill" FAIL "$p"
  k -n "$NS_SQL" annotate sqldatabasegroup kit-echo "$A_MOVE_PRIMARY_TO=c" --overwrite >/dev/null
else
  crit "move survives a leader kill" SKIP "planned moves off"
fi
crit "kill at every step (SQLOP_FAULT_AT)" SKIP "the fault-point hook is not in the operator (listed as a needed hook)"
crit_converges "$CONVERGE_SECONDS"
evaluate "$t0" "$(now)" "" ""
crit_outage "kit-echo" 15
result_end
