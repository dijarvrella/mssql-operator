#!/usr/bin/env bash
# T11b: network split between two members only (a <-> b on 5022), c reaches both. Mode E: every
# group still has a connected synchronized secondary, so NO database may be interrupted and no role
# changes. Needs --allow-privileged (see T11).
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T11b "network split: a <-> b only" "$@"
require_privileged; require_load; require_converged; steady
pa=$(member_pod a); ipb=$(member_ip b)
t0=$(now)
on_exit "netcut_clear $NS_SQL $pa sqlservr"
netcut_add "$NS_SQL" "$pa" sqlservr \
  "KITIN -s $ipb -p tcp --dport 5022 -j DROP" "KITIN -s $ipb -p tcp --sport 5022 -j DROP" \
  "KITOUT -d $ipb -p tcp --dport 5022 -j DROP" "KITOUT -d $ipb -p tcp --sport 5022 -j DROP"
sleep "${CUT_SECONDS:-60}"
netcut_clear "$NS_SQL" "$pa" sqlservr
crit_converges "$CONVERGE_SECONDS"
evaluate "$t0" "$(now)" "" ""
crit_outage "" 0
before=$(jq -r '.groups | map("\(.name)=\(.primary)") | join(",")' <(head -1 "$RES_DIR/groups.jsonl"))
after=$(groups_json | jq -r 'map("\(.name)=\(.primary)") | join(",")')
[ "$before" = "$after" ] && crit "no role change" PASS "" || crit "no role change" FAIL "$before -> $after"
result_end
