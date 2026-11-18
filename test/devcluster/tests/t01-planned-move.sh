#!/usr/bin/env bash
# T01 (design 10.3) and T03P (write after promotion): planned move of ONE database under load,
# kit-echo from its primary to another member, then back.
#  T01: outage <= 15 s, no other database affected, criteria 1-2.
#  T03P: time from the moment the new primary accepts a probe write to the first write the CLIENT
#        gets acknowledged through the Service (EndpointSlice switch + reconnect), recorded.
# After each move every replica must be SYNCHRONIZED from the primary's view (the first real-SQL runs
# saw the third replica left NOT SYNCHRONIZING while the move reported Done).
# Needs the planned-moves overlay (operator flag AND spec.failover.plannedMoves); SKIP otherwise.
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T01 "planned move of one database under load (+ T03P timing)" "$@"
feature_planned_moves || result_skip "planned moves are off: apply deploy/dev/rendered/planned-moves.yaml (or kind-planned-moves) first (design 13.3)"
require_load; require_converged; steady
g=kit-echo; db=${GROUP_DB[$g]}
from=$(groups_json | jq -r --arg g "$g" '.[] | select(.name == $g) | .primary')
to=a; [ "$from" = a ] && to=b
move() { # move GROUP TO -> seconds until the recorded primary is TO
  local s; s=$(epoch)
  k -n "$NS_SQL" annotate sqldatabasegroup "$1" "$A_MOVE_PRIMARY_TO=$2" --overwrite >/dev/null
  for _ in $(seq 1 120); do
    [ "$(groups_json | jq -r --arg g "$1" '.[] | select(.name == $g) | "\(.primary)/\(.phase)"')" = "$2/Healthy" ] && { echo $(( $(epoch) - s )); return 0; }
    sleep 1
  done
  echo $(( $(epoch) - s )); return 1
}
t0=$(now)
if secs=$(move "$g" "$to"); then crit "move $from -> $to completes" PASS "${secs}s"; else crit "move $from -> $to completes" FAIL "after ${secs}s: $(groups_json | jq -c --arg g "$g" '.[] | select(.name == $g)')"; fi
sleep 10; t1=$(now)
crit_all_synchronized "$g"
evaluate "$t0" "$t1" "$g" 15
promo=$(jq -r --arg d "$db" '[.primaryChanges[]? | select(.database == $d)][0].at // ""' "$RES_DIR/analyze.json")
firstack=$(jq -r --arg g "$g" '.[] | select(.name == $g) | [.outages[]? | .to][0] // ""' "$RES_DIR/check.json")
if [ -n "$promo" ] && [ -n "$firstack" ]; then
  d=$(python3 -c "import sys,datetime as D; f=lambda s: D.datetime.fromisoformat(s.replace('Z','+00:00')); print(round((f(sys.argv[2])-f(sys.argv[1])).total_seconds(),2))" "$promo" "$firstack")
  crit "T03P: first client-acknowledged write after promotion" PASS "${d}s after the new primary accepted a probe write ($promo -> $firstack)"
else
  crit "T03P: first client-acknowledged write after promotion" PASS "no client-visible outage (promotion $promo)"
fi
off=$(jq -r '.groups[]? | select(.move != null) | .name' "$RES_DIR/groups.jsonl" 2>/dev/null | sort -u | tr '\n' ' ')
note "groups that showed a PlannedMove condition: $off"
if secs=$(move "$g" "$from"); then crit "move back $to -> $from" PASS "${secs}s"; else crit "move back $to -> $from" FAIL "after ${secs}s"; fi
crit_all_synchronized "$g"
crit_converges "$CONVERGE_SECONDS"
result_end
