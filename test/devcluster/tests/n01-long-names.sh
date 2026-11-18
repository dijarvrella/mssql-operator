#!/usr/bin/env bash
# N01 (kit): names at the limits. The six kit groups already use a 59-character object name (the
# longest whose Service "sql-<name>" fits 63) and a 61-character database name (AG_ + 61 = 64, the
# longest availability group name SQL Server accepts for CLUSTER_TYPE EXTERNAL). This test seeds a
# database with a 101-character name (the CRD maximum) and applies a group for it: the operator
# should refuse it up front (Invalid) instead of trying CREATE AVAILABILITY GROUP. Cleans up after.
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init N01 "names: database name over the availability-group limit" "$@"
require_converged; require_kit_image
db=KIT_N01_$(printf 'x%.0s' $(seq 1 93)); g=kit-n01-long
[ "${#db}" = 101 ] || die "test bug: name length ${#db}"
on_exit "k -n $NS_SQL annotate sqldatabasegroup $g $A_CONFIRM_DELETE=$g --overwrite >/dev/null 2>&1; k -n $NS_SQL delete sqldatabasegroup $g --ignore-not-found --wait=false >/dev/null 2>&1; member_sql a \"IF DB_ID(N'$db') IS NOT NULL AND NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = N'$db' AND replica_id IS NOT NULL) DROP DATABASE [$db]\" >/dev/null 2>&1 || true"
k -n "$NS_SQL" delete job kit-seed-n01 --ignore-not-found >/dev/null
seed_job_yaml a 5 "$db" | sed 's/name: kit-seed-a/name: kit-seed-n01/' | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
k -n "$NS_SQL" wait --for=condition=Complete --timeout=600s job/kit-seed-n01 >/dev/null
cat <<EOG | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
apiVersion: $API_VERSION
kind: SQLDatabaseGroup
metadata: {name: $g, namespace: $NS_SQL, labels: {$KIT_LABEL_KEY: $KIT_LABEL_VAL}}
spec: {instanceSet: $SET, databaseName: $db, placement: {preferredPrimary: a}, resync: {automaticRejoin: false}}
EOG
sleep 45
st=$(k -n "$NS_SQL" get sqldatabasegroup "$g" -o json | jq -c '{phase: .status.phase, conditions: [(.status.conditions // [])[] | select(.status == "True" or .type == "Valid") | {type, status, reason, message}]}')
printf '%s\n' "$st" > "$RES_DIR/n01-status.json"
sig=other
jq -e '.conditions[] | select(.type == "Blocked" and .reason == "CreateFailed" and (.message | contains("19544")))' >/dev/null <<<"$st" && sig=createfailed-19544
if [ "$(jq -r .phase <<<"$st")" = Invalid ]; then
  crit "database name longer than 61 refused by validation" PASS "$st"
else
  crit "database name longer than 61 refused by validation" FAIL "$st" "" "$sig"
fi
result_end
