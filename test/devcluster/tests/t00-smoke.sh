#!/usr/bin/env bash
# T00 (kit): the installed tier works end to end before any fault: set Ready, every group Healthy at
# its preferred primary with an address, the long and the hyphenated names work, tenant logins are
# ready and their Secrets exist, every load generator gets writes acknowledged.
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T00 "smoke: tier, groups, names, logins, load" "$@"
require_load
steady 30
from=$T_START; to=$(now)

set_phase=$(k -n "$NS_SQL" get sqlinstanceset "$SET" -o jsonpath='{.status.phase}')
[ "$set_phase" = Ready ] && crit "instance set Ready" PASS "" || crit "instance set Ready" FAIL "phase $set_phase"

gj=$(groups_json)
for g in "${KIT_GROUPS[@]}"; do
  row=$(jq -c --arg g "$g" '.[] | select(.name == $g)' <<<"$gj")
  ph=$(jq -r '.phase' <<<"$row"); pr=$(jq -r '.primary' <<<"$row"); ep=$(jq -r '.endpoint // ""' <<<"$row")
  sy=$(jq -r '.synced' <<<"$row"); bl=$(jq -r '.blocked // ""' <<<"$row")
  if [ "$pr" = "${GROUP_PREFERRED[$g]}" ] && [ -n "$ep" ] && [ "$sy" = true ] && [ -z "$bl" ]; then
    crit "group $g serves from its preferred primary, all replicas SYNCHRONIZED" PASS "primary $pr endpoint $ep"
  else
    crit "group $g serves from its preferred primary, all replicas SYNCHRONIZED" FAIL "$row"
  fi
  sig=other; [ "$ph" = Blocked ] && [ -z "$bl" ] && [ "$sy" = true ] && [ -n "$ep" ] && sig=blocked-false-synced
  [ "$ph" = Healthy ] && crit "group $g phase Healthy" PASS "" || crit "group $g phase Healthy" FAIL "phase $ph (Blocked condition: ${bl:-none}, synchronized: $sy, address: ${ep:-none})" "" "$sig"
  svc=$(k -n "$NS_SQL" get service "sql-$g" -o name 2>/dev/null || true)
  [ -n "$svc" ] && crit "client Service sql-$g exists" PASS "" || crit "client Service sql-$g exists" FAIL "missing"
done
ag=$(k -n "$NS_SQL" get sqldatabasegroup kit-bravo-shop -o jsonpath='{.status.availabilityGroupName}')
[ "$ag" = AG_KIT_Bravo_Shop ] && crit "hyphenated name maps to AG_KIT_Bravo_Shop" PASS "" || crit "hyphenated name maps to AG_KIT_Bravo_Shop" FAIL "got '$ag'"

for t in "$NS_TA:kit-alpha" "$NS_TB:kit-charlie"; do
  ns=${t%%:*}; g=${t#*:}
  lr=$(k -n "$NS_SQL" get sqldatabasegroup "$g" -o json | jq -r '(.status.conditions // [])[] | select(.type == "LoginsReady") | "\(.status) \(.reason)"')
  [[ "$lr" == True* ]] && crit "tenant login of $g ready" PASS "$lr" || crit "tenant login of $g ready" FAIL "LoginsReady: ${lr:-absent}"
  keys=$(k -n "$ns" get secret oms-sql-login -o json 2>/dev/null | jq -r '.data | keys | join(",")' || true)
  [[ "$keys" == *DB_CONNECTION* ]] && crit "tenant Secret in $ns" PASS "keys $keys" || crit "tenant Secret in $ns" FAIL "keys: ${keys:-none}"
done

evaluate "$from" "$to" "" ""
acks=$(jq '[.[] | .acknowledged // 0] | min' "$RES_DIR/check.json")
[ "${acks:-0}" -gt 0 ] && crit "every database acknowledged writes" PASS "minimum $acks" || crit "every database acknowledged writes" FAIL "minimum ${acks:-0}"
result_end
