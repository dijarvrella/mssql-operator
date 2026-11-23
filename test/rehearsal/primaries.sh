#!/usr/bin/env bash
# Primaries per node (read-only). On every SQL pod of the chosen tier(s), reads the local replica's
# role in each availability group (sys.dm_hadr_availability_replica_states, is_local = 1) and the
# databases that are in no group, then prints the primary of every group and the a/b/c count of
# primaries per node. Exit 1 when a group has no primary or more than one, or a pod could not be read.
#
#   primaries.sh [--tier old|new|all] [--pod ns/pod[:container]]... [--out FILE]
set -uo pipefail
RH_TOOL=primaries
# shellcheck source=lib/common.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

out=""
tier=all
while [ $# -gt 0 ]; do
  case "$1" in
    --tier) rh_need_val "$@"; tier=$2; shift 2 ;;
    --pod) rh_need_val "$@"; RH_TARGET_ARGS+=(--pod "$2"); shift 2 ;;
    --out) rh_need_val "$@"; out=$2; shift 2 ;;
    -h | --help) sed -n '2,8p' "$0"; exit 0 ;;
    *) rh_die "unknown argument $1" ;;
  esac
done
[ "${#RH_TARGET_ARGS[@]}" -gt 0 ] && [ "$tier" = all ] && tier=""
[ -z "$tier" ] || RH_TARGET_ARGS+=(--tier "$tier")

rh_guard
[ -n "$out" ] || out="$(rh_outdir primaries)/primaries-$(rh_ts).rows"

# COLLATE DATABASE_DEFAULT: the DMVs and sys.databases use different collations (Msg 451 in UNION).
Q="SET NOCOUNT ON;
SELECT ag.name COLLATE DATABASE_DEFAULT, ar.replica_server_name COLLATE DATABASE_DEFAULT,
       ars.role_desc COLLATE DATABASE_DEFAULT, ISNULL(ars.connected_state_desc, '') COLLATE DATABASE_DEFAULT,
       ISNULL(ars.synchronization_health_desc, '') COLLATE DATABASE_DEFAULT
FROM sys.dm_hadr_availability_replica_states AS ars
JOIN sys.availability_replicas AS ar ON ar.replica_id = ars.replica_id
JOIN sys.availability_groups AS ag ON ag.group_id = ars.group_id
WHERE ars.is_local = 1
UNION ALL
SELECT d.name COLLATE DATABASE_DEFAULT, CONVERT(sysname, @@SERVERNAME) COLLATE DATABASE_DEFAULT,
       'STANDALONE', d.state_desc COLLATE DATABASE_DEFAULT, ''
FROM sys.databases AS d
WHERE d.database_id > 4 AND d.replica_id IS NULL
ORDER BY 1;"
rh_assert_readonly "$Q"

ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)
: >"$out"
targets=$(rh_target_list) || exit $?
while read -r -u 3 ns pod c; do
  node=$(rh_k -n "$ns" get pod "$pod" -o jsonpath='{.spec.nodeName}' 2>/dev/null)
  [ -n "$node" ] || node="?"
  if rows=$(rh_sql "$ns" "$pod" "$c" localhost master "$Q" 2>&1); then
    printf '%s\n' "$rows" | awk -F'|' -v OFS='|' -v p="$ts|$ns|$pod|$node" 'NF >= 3 {print p, $0}' >>"$out"
  else
    msg=$(printf '%s' "$rows" | tr '\n|' '  ' | cut -c1-200)
    printf '%s|%s|%s|%s|%s|%s|ERROR\n' "$ts" "$ns" "$pod" "$node" "$msg" "" >>"$out"
  fi
done 3<<<"$targets"

rh_log "rows: $out"
"$RH_PY" "$RH_LIB/analyze.py" primaries --rows "$out"
