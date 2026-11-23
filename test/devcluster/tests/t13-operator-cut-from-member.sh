#!/usr/bin/env bash
# T13 (design 10.3): the operator cut from member a only (a still reaches its peers).
# Expected: no failover, member a reported unreachable, no database interrupted.
# Two methods, both recorded:
#  1. NetworkPolicy (needs only namespace rights): an egress policy on the operator pods allowing
#     everything except a's pod IP. Calico keeps established flows, so the operator's pooled
#     connection to a keeps working: this method alone is NOT a cut. Recorded as an observation.
#  2. iptables in a's network namespace dropping 1433 from the operator pods (--allow-privileged).
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T13 "operator cut from member a" "$@"
require_own_operator
require_load; require_converged; steady
pa=$(member_pod a); ipa=$(member_ip a)
t0=$(now)
cat <<EOP | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: kit-cut-operator-from-a, namespace: $NS_OP, labels: {$KIT_LABEL_KEY: $KIT_LABEL_VAL}}
spec:
  podSelector: {matchLabels: {control-plane: controller-manager}}
  policyTypes: [Egress]
  egress:
  - to: [{ipBlock: {cidr: 0.0.0.0/0, except: [$ipa/32]}}]
EOP
on_exit "k -n $NS_OP delete networkpolicy kit-cut-operator-from-a --ignore-not-found >/dev/null"
sleep 60
reach=$(k -n "$NS_SQL" get sqlinstanceset "$SET" -o json | jq -r '.status.members[] | select(.name == "a") | .reachable // false')
note "policy method: after 60 s member a reachable=$reach (true means established flows survived the policy, as Calico does)"
crit "policy-only cut (observation)" PASS "member a reachable=$reach after 60 s"
if [ "$ALLOW_PRIVILEGED" = 1 ]; then
  ops=$(k -n "$NS_OP" get pod -l control-plane=controller-manager -o jsonpath='{.items[*].status.podIP}')
  rules=(); for ip in $ops; do rules+=("KITIN -s $ip -p tcp --dport 1433 -j DROP" "KITOUT -d $ip -p tcp --sport 1433 -j DROP"); done
  on_exit "netcut_clear $NS_SQL $pa sqlservr"
  netcut_add "$NS_SQL" "$pa" sqlservr "${rules[@]}"
  sleep 90
  reach=$(k -n "$NS_SQL" get sqlinstanceset "$SET" -o json | jq -r '.status.members[] | select(.name == "a") | "\(.reachable // false) failures=\(.consecutiveProbeFailures // 0)"')
  [[ "$reach" == false* ]] && crit "operator reports member a unreachable" PASS "$reach" || crit "operator reports member a unreachable" FAIL "$reach"
  netcut_clear "$NS_SQL" "$pa" sqlservr
else
  crit "operator reports member a unreachable" SKIP "needs --allow-privileged"
fi
k -n "$NS_OP" delete networkpolicy kit-cut-operator-from-a --ignore-not-found >/dev/null
before=$(jq -r '.groups | map("\(.name)=\(.primary)") | join(",")' <(head -1 "$RES_DIR/groups.jsonl"))
after=$(groups_json | jq -r 'map("\(.name)=\(.primary)") | join(",")')
[ "$before" = "$after" ] && crit "no failover" PASS "" || crit "no failover" FAIL "$before -> $after"
crit_converges "$CONVERGE_SECONDS"
evaluate "$t0" "$(now)" "" ""
crit_outage "" 0
result_end
