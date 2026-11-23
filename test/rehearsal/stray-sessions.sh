#!/usr/bin/env bash
# Stray-session finder (read-only). Lists the user sessions that use a database on the chosen SQL
# pods (default: the old tier), by session database or by a DATABASE lock in it: session id, login,
# client host and address, program, status, login time, last request end, running command.
# Run it after a cutover to find who still holds a session in the old copy, or before one (the
# move refuses while the source has a session in the database). It prints the KILL statements a
# person may run after checking; it never runs them. Exit 0: none, 1: sessions found, 2: error.
#
#   stray-sessions.sh --db NAME [--tier old|new|all] [--pod ns/pod[:c]]... [--ignore-login LOGIN]...
set -uo pipefail
RH_TOOL=stray-sessions
# shellcheck source=lib/common.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

db="" tier=old
ignore=()
while [ $# -gt 0 ]; do
  case "$1" in
    --db) rh_need_val "$@"; db=$2; shift 2 ;;
    --tier) rh_need_val "$@"; tier=$2; shift 2 ;;
    --pod) rh_need_val "$@"; RH_TARGET_ARGS+=(--pod "$2"); shift 2 ;;
    --ignore-login) rh_need_val "$@"; ignore+=("$2"); shift 2 ;;
    -h | --help) sed -n '2,10p' "$0"; exit 0 ;;
    *) rh_die "unknown argument $1" ;;
  esac
done
[ -n "$db" ] || rh_die "--db NAME is required"
rh_check_name db "$db"
for l in "${ignore[@]}"; do [[ "$l" =~ ^[A-Za-z0-9_.\\-]{1,128}$ ]] || rh_die "login '$l' has characters this tool does not accept"; done
[ "${#RH_TARGET_ARGS[@]}" -gt 0 ] && [ "$tier" = old ] && tier=""
[ -z "$tier" ] || RH_TARGET_ARGS+=(--tier "$tier")

rh_guard

not_in=""
for l in "${ignore[@]}"; do not_in+="${not_in:+, }N'$l'"; done
filter=""
[ -z "$not_in" ] || filter="AND s.login_name NOT IN ($not_in)"

Q="SET NOCOUNT ON;
DECLARE @db sysname = N'$db';
SELECT 'DB', ISNULL(d.state_desc, 'ABSENT'), ISNULL(CONVERT(varchar(36), d.replica_id), 'no group'),
       ISNULL(d.user_access_desc, ''), CONVERT(sysname, @@SERVERNAME), '', '', '', '', '', ''
FROM (SELECT 1 AS one) AS x LEFT JOIN sys.databases AS d ON d.name = @db;
SELECT 'S', s.session_id, s.login_name, ISNULL(REPLACE(s.host_name, '|', '/'), ''),
       ISNULL(c.client_net_address, ''), ISNULL(REPLACE(s.program_name, '|', '/'), ''), s.status,
       CONVERT(varchar(19), s.login_time, 126), ISNULL(CONVERT(varchar(19), s.last_request_end_time, 126), ''),
       ISNULL(r.command, ''), CASE WHEN s.database_id = DB_ID(@db) THEN 'current db' ELSE 'lock' END
FROM sys.dm_exec_sessions AS s
LEFT JOIN sys.dm_exec_connections AS c ON c.session_id = s.session_id AND c.parent_connection_id IS NULL
LEFT JOIN sys.dm_exec_requests AS r ON r.session_id = s.session_id
WHERE s.is_user_process = 1 AND s.session_id <> @@SPID $filter
  AND DB_ID(@db) IS NOT NULL
  AND (s.database_id = DB_ID(@db)
       OR EXISTS (SELECT 1 FROM sys.dm_tran_locks AS l
                  WHERE l.request_session_id = s.session_id AND l.resource_type = 'DATABASE'
                    AND l.resource_database_id = DB_ID(@db)))
ORDER BY s.login_name, s.session_id;"
rh_assert_readonly "$Q"

found=0 failed=0
targets=$(rh_target_list) || exit $?
while read -r -u 3 ns pod c; do
  if ! rows=$(rh_sql "$ns" "$pod" "$c" localhost master "$Q" 2>&1); then
    echo "$ns/$pod: ERROR $(printf '%s' "$rows" | tr '\n' ' ' | cut -c1-200)"
    failed=1
    continue
  fi
  n=$(printf '%s\n' "$rows" | grep -c '^S|' || true)
  state=$(printf '%s\n' "$rows" | awk -F'|' '$1 == "DB" {print "database " $2 ", " ($3 == "no group" ? "in no group" : "in a group") (length($4) ? ", " $4 : "")}')
  echo "$ns/$pod: $db: ${state:-unknown}; $n session(s)"
  if [ "$n" -gt 0 ]; then
    found=1
    printf '%s\n' "$rows" | awk -F'|' '$1 == "S" {
      printf "  spid %-5s login %-28s host %-22s addr %-15s program %-30s %-9s login %s last %s %s (%s)\n",
        $2, $3, $4, $5, substr($6, 1, 30), $7, $8, $9, $10, $11 }'
    echo "  to clear after checking each one (not run by this tool):"
    printf '%s\n' "$rows" | awk -F'|' '$1 == "S" { printf "    KILL %s;  -- %s from %s\n", $2, $3, $4 }'
  fi
done 3<<<"$targets"
[ "$failed" = 0 ] || exit 2
exit "$found"
