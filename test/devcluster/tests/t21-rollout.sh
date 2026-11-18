#!/usr/bin/env bash
# T21 (design 10.3, 1.2 staged rollout): change spec.image to another digest of the same SQL Server
# build (ROLLOUT_IMAGE, default 2025-CU11-ubuntu-22.04; the base is 2025-CU11-ubuntu-24.04), under load.
#  Planned moves on: every member is drained (primaries moved), restarted, verified, one at a time;
#   each database's outage <= 15 s; then the image is set back (ROLLBACK=0 skips that).
#  Planned moves off (default): the restart coordinator must refuse to restart a member that holds
#   primaries: no pod restarts, a condition says why; the image is then set back.
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T21 "staged rollout of a new SQL image digest" "$@"
ROLLOUT_IMAGE="${ROLLOUT_IMAGE:-mcr.microsoft.com/mssql/server@sha256:ee45df93117986941f5e47e1b074897b115c62d6733f2f0b24b1d51259a77723}"
require_load; require_converged; steady
old=$(k -n "$NS_SQL" get sqlinstanceset "$SET" -o jsonpath='{.spec.image}')
[ "$old" != "$ROLLOUT_IMAGE" ] || ROLLOUT_IMAGE="mcr.microsoft.com/mssql/server@sha256:05644dad1266ca3d445d1e8f6d2ebb9a6a03df9a39376e0f7b48917356dca9d9"
uids() { k -n "$NS_SQL" get pods -l "$L_ROLE=sql" -o jsonpath='{range .items[*]}{.metadata.name}={.metadata.uid} {end}'; }
setimg() { k -n "$NS_SQL" patch sqlinstanceset "$SET" --type=merge -p "{\"spec\":{\"image\":\"$1\"}}" >/dev/null; note "spec.image -> $1"; }
u0=$(uids); t0=$(now)
on_exit "k -n $NS_SQL patch sqlinstanceset $SET --type=merge -p '{\"spec\":{\"image\":\"$old\"}}' >/dev/null"
setimg "$ROLLOUT_IMAGE"
if feature_planned_moves; then
  ok=0
  for _ in $(seq 1 540); do
    up=$(k -n "$NS_SQL" get sqlinstanceset "$SET" -o json | jq -r --arg i "$ROLLOUT_IMAGE" '[.status.members[] | select(.image == $i and .upToDate and .ready)] | length')
    [ "$up" = 3 ] && [ "$(k -n "$NS_SQL" get sqlinstanceset "$SET" -o jsonpath='{.status.phase}')" = Ready ] && { ok=1; break; }
    sleep 5
  done
  [ "$ok" = 1 ] && crit "all members restarted on the new digest" PASS "" || crit "all members restarted on the new digest" FAIL "$(k -n "$NS_SQL" get sqlinstanceset "$SET" -o json | jq -c '{phase: .status.phase, rollout: .status.rollout, members: [.status.members[] | {name, image, upToDate, ready}]}')"
  crit_converges "$CONVERGE_SECONDS"
  evaluate "$t0" "$(now)" "${KIT_GROUPS[*]}" 15
  if [ "${ROLLBACK:-1}" = 1 ]; then
    t2=$(now); setimg "$old"
    for _ in $(seq 1 540); do
      up=$(k -n "$NS_SQL" get sqlinstanceset "$SET" -o json | jq -r --arg i "$old" '[.status.members[] | select(.image == $i and .upToDate and .ready)] | length')
      [ "$up" = 3 ] && break; sleep 5
    done
    [ "$up" = 3 ] && crit "rollback to the previous digest" PASS "" || crit "rollback to the previous digest" FAIL "$up of 3 members back"
    crit_converges "$CONVERGE_SECONDS"
    note "rollback window $t2 .. $(now)"
  fi
else
  sleep 120
  u1=$(uids)
  [ "$u0" = "$u1" ] && crit "no member restarted while it holds primaries (planned moves off)" PASS "" ||
    crit "no member restarted while it holds primaries (planned moves off)" FAIL "$u0 -> $u1"
  conds=$(k -n "$NS_SQL" get sqlinstanceset "$SET" -o json | jq -c '[(.status.conditions // [])[] | select(.type | test("Rollout|PlannedMoves")) | {type, status, reason, message}]')
  [ "$(jq '[.[] | select(.status == "True" and .type == "RolloutBlocked") , select(.type == "PlannedMovesAllowed" and .status == "False")] | length' <<<"$conds")" -gt 0 ] &&
    crit "the refusal is visible as a condition" PASS "$conds" || crit "the refusal is visible as a condition" FAIL "$conds"
  crit "staged rollout under load" SKIP "needs planned moves (apply the planned-moves overlay)"
  setimg "$old"
  sleep 30
  crit_converges "$CONVERGE_SECONDS"
  evaluate "$t0" "$(now)" "" ""
  crit_outage "" 0
fi
result_end
