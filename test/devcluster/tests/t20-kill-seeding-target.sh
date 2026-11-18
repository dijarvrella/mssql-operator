#!/usr/bin/env bash
# T20 (design 10.3), with a slow seeding: a new group whose database is large enough that automatic
# seeding takes a while (SEED_MB_BIG, default 2000 MB; the kind workflow uses less), and the pod of a
# member being seeded is killed during the seeding. Pass: seeding restarts cleanly (no stale-name
# failure, no StaleCopy block), the group ends Healthy, nothing else is interrupted.
# The log-backup half of T19 (no 1412 while the job runs) needs the backup job: not in the dev tier.
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init T20 "kill a seeding target during automatic seeding" "$@"
require_load; require_converged; require_kit_image
k -n "$NS_SQL" delete job kit-seed-hotel --ignore-not-found >/dev/null
seed_job_yaml b "${SEED_MB_BIG:-2000}" KIT_Hotel | sed 's/name: kit-seed-b/name: kit-seed-hotel/' | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
k -n "$NS_SQL" wait --for=condition=Complete --timeout=3600s job/kit-seed-hotel >/dev/null
note "KIT_Hotel seeded on b: $(k -n "$NS_SQL" logs job/kit-seed-hotel 2>/dev/null | tail -1)"
steady
t0=$(now)
cat <<EOG | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
apiVersion: $API_VERSION
kind: SQLDatabaseGroup
metadata: {name: kit-hotel, namespace: $NS_SQL, labels: {$KIT_LABEL_KEY: $KIT_LABEL_VAL}}
spec: {instanceSet: $SET, databaseName: KIT_Hotel, placement: {preferredPrimary: b}, resync: {automaticRejoin: false}}
EOG
target=""
for _ in $(seq 1 120); do
  st=$(k -n "$NS_SQL" get sqldatabasegroup kit-hotel -o json)
  ph=$(jq -r '.status.phase // ""' <<<"$st")
  target=$(jq -r '[.status.replicas[]? | select(.joined == true and .role == "SECONDARY" and .synchronizationState != "SYNCHRONIZED") | .member][0] // ""' <<<"$st")
  [ "$ph" = Seeding ] && [ -n "$target" ] && break
  [ "$ph" = Healthy ] && break
  sleep 2
done
if [ -z "$target" ]; then
  crit "seeding observed long enough to kill its target" SKIP "seeding was not observed in progress (phase $ph): use a larger SEED_MB_BIG"
else
  note "killing $(member_pod "$target") while it is being seeded"
  k -n "$NS_SQL" delete pod "$(member_pod "$target")" --grace-period=0 --force >/dev/null 2>&1
  crit "seeding observed long enough to kill its target" PASS "target $target"
fi
ok=0
for _ in $(seq 1 360); do
  st=$(k -n "$NS_SQL" get sqldatabasegroup kit-hotel -o json)
  [ "$(jq -r '.status.phase' <<<"$st")" = Healthy ] && { ok=1; break; }
  sleep 5
done
b=$(jq -r '((.status.conditions // [])[] | select(.type == "Blocked" and .status == "True") | .reason) // ""' <<<"$st")
[ "$ok" = 1 ] && crit "kit-hotel Healthy after the restart (seeding restarted cleanly)" PASS "" ||
  crit "kit-hotel Healthy after the restart (seeding restarted cleanly)" FAIL "phase $(jq -r .status.phase <<<"$st") blocked=$b"
[ "$b" != StaleCopy ] && crit "no stale-name block" PASS "" || crit "no stale-name block" FAIL "StaleCopy"
restore_no_primary
crit_converges "$CONVERGE_SECONDS"
# the killed member held two of the kit's primaries: those databases are interrupted before SQLOP-6
affected=""; [ -n "$target" ] && affected=$(jq -r --arg m "$target" '.groups | map(select(.primary == $m) | .name) | join(" ")' <(head -1 "$RES_DIR/groups.jsonl"))
evaluate "$t0" "$(now)" "" "" "$target"
crit_outage "$affected" 100000
result_end
