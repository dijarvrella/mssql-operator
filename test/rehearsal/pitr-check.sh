#!/usr/bin/env bash
# Backup chain / point-in-time restore check.
#
#   pitr-check.sh plan --db D --stopat YYYY-MM-DDTHH:MM:SS [--tier old|new|all] [--pod ns/pod[:c]]...
#                      [--scratch NAME] [--allow-copy-only]                                (read-only)
#       Reads msdb backup history for D from every chosen SQL pod (both tiers by default: a moved
#       database's chain starts on the old tier and goes on on the new one), merges it by backup set,
#       keeps the newest family, picks full [+ differential] + the unbroken log chain up to the stop
#       time (UTC) and writes the RESTORE script into a scratch database. Reports a gap or a missing
#       piece instead. No database is touched.
#   pitr-check.sh run --db D --stopat T --on ns/pod[:c] --sql FILE --source-host H [--scratch NAME]
#                     [--keep] [--tolerance 1]                                              (dev write)
#       Runs the script on that pod (the instance needs the S3 credential for the backup URLs),
#       compares the probe rows: per run id, rows in the scratch copy against rows in the live
#       database (through --source-host) with server_ts <= stop time; then drops the scratch
#       database unless --keep. Refuses unless REHEARSAL_ALLOW_WRITES=yes-dev; the scratch name must
#       start with sqlop_pitr_ and must not exist.
# Times are UTC; the tool converts using each instance's own offset (SYSDATETIME - SYSUTCDATETIME).
set -uo pipefail
RH_TOOL=pitr-check
# shellcheck source=lib/common.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

cmd="${1:-}"
[ $# -eq 0 ] || shift
db="" stopat="" tier=all scratch="" allow_copy=0 on="" sqlfile="" source_host="" keep=0 tolerance=1
while [ $# -gt 0 ]; do
  case "$1" in
    --db) rh_need_val "$@"; db=$2; shift 2 ;;
    --stopat) rh_need_val "$@"; stopat=$2; shift 2 ;;
    --tier) rh_need_val "$@"; tier=$2; shift 2 ;;
    --pod) rh_need_val "$@"; RH_TARGET_ARGS+=(--pod "$2"); shift 2 ;;
    --scratch) rh_need_val "$@"; scratch=$2; shift 2 ;;
    --allow-copy-only) allow_copy=1; shift ;;
    --on) rh_need_val "$@"; on=$2; shift 2 ;;
    --sql) rh_need_val "$@"; sqlfile=$2; shift 2 ;;
    --source-host) rh_need_val "$@"; source_host=$2; shift 2 ;;
    --keep) keep=1; shift ;;
    --tolerance) rh_need_val "$@"; tolerance=$2; shift 2 ;;
    *) rh_die "unknown argument $1" ;;
  esac
done
case "$cmd" in
  plan | run) ;;
  -h | --help | '') sed -n '2,21p' "$0"; exit 0 ;;
  *) rh_die "unknown command '$cmd' (plan, run)" ;;
esac
[ -n "$db" ] || rh_die "--db is required"
rh_check_name db "$db"
[[ "$stopat" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z?$ ]] || rh_die "--stopat must be YYYY-MM-DDTHH:MM:SS (UTC)"
stopat=${stopat%Z}
[ -n "$scratch" ] || scratch="sqlop_pitr_$(printf '%s' "$db" | tr -c 'A-Za-z0-9_' '_' | cut -c1-60)"
[[ "$scratch" =~ ^sqlop_pitr_[A-Za-z0-9_]{1,100}$ ]] || rh_die "--scratch must match sqlop_pitr_[A-Za-z0-9_]+"
[[ "$tolerance" =~ ^[0-9]{1,6}$ ]] || rh_die "--tolerance must be a whole number"

rh_guard
outdir=$(rh_outdir "pitr/$db")

if [ "$cmd" = plan ]; then
  [ "${#RH_TARGET_ARGS[@]}" -gt 0 ] && [ "$tier" = all ] && tier=""
  [ -z "$tier" ] || RH_TARGET_ARGS+=(--tier "$tier")
  QSETS="SET NOCOUNT ON;
SELECT CONVERT(varchar(36), b.backup_set_uuid), CONVERT(varchar(36), b.family_guid), b.type,
       CONVERT(varchar(1), b.is_copy_only), CONVERT(varchar(40), b.first_lsn), CONVERT(varchar(40), b.last_lsn),
       CONVERT(varchar(40), b.checkpoint_lsn), ISNULL(CONVERT(varchar(40), b.database_backup_lsn), '0'),
       ISNULL(CONVERT(varchar(40), b.differential_base_lsn), '0'), CONVERT(varchar(23), b.backup_start_date, 126),
       CONVERT(varchar(23), b.backup_finish_date, 126), DATEDIFF(MINUTE, SYSUTCDATETIME(), SYSDATETIME()),
       m.family_sequence_number, REPLACE(m.physical_device_name, '|', '%7C'), CONVERT(sysname, @@SERVERNAME),
       ISNULL(CONVERT(varchar(36), b.differential_base_guid), '')
FROM msdb.dbo.backupset AS b
JOIN msdb.dbo.backupmediafamily AS m ON m.media_set_id = b.media_set_id
WHERE b.database_name = N'$db' AND b.type IN ('D', 'I', 'L') AND b.backup_finish_date IS NOT NULL
  AND b.backup_finish_date >= DATEADD(DAY, -35, SYSDATETIME());"
  QFILES="SET NOCOUNT ON;
SELECT CONVERT(varchar(36), b.backup_set_uuid), f.logical_name, f.file_type
FROM msdb.dbo.backupfile AS f
JOIN msdb.dbo.backupset AS b ON b.backup_set_id = f.backup_set_id
WHERE b.database_name = N'$db' AND b.type = 'D' AND f.is_present = 1
  AND b.backup_finish_date >= DATEADD(DAY, -35, SYSDATETIME())
ORDER BY b.backup_set_uuid, f.file_type, f.file_number;"
  rh_assert_readonly "$QSETS"
  rh_assert_readonly "$QFILES"
  rows="$outdir/backupsets-$(rh_ts).rows"
  files="$rows.files"
  : >"$rows"
  : >"$files"
  targets=$(rh_target_list) || exit $?
  while read -r -u 3 ns pod c; do
    if ! rh_sql "$ns" "$pod" "$c" localhost msdb "$QSETS" >>"$rows"; then rh_die "cannot read backup history on $ns/$pod"; fi
    if ! rh_sql "$ns" "$pod" "$c" localhost msdb "$QFILES" >>"$files"; then rh_die "cannot read backup files on $ns/$pod"; fi
    rh_log "$ns/$pod: history read"
  done 3<<<"$targets"
  extra=()
  [ "$allow_copy" = 0 ] || extra+=(--allow-copy-only)
  out="$outdir/restore-$scratch-$(printf '%s' "$stopat" | tr -d ':-').sql"
  "$RH_PY" "$RH_LIB/analyze.py" pitr --rows "$rows" --files "$files" --db "$db" --stopat "$stopat" \
    --scratch "$scratch" --out "$out" "${extra[@]}"
  rc=$?
  [ "$rc" != 0 ] || echo "next (dev write, after the owner's go): $0 run --db $db --stopat $stopat --on <ns/pod> --sql $out --source-host <listener or group Service> --scratch $scratch"
  echo "note: the script assumes the restoring instance is on UTC; check its offset before running."
  exit "$rc"
fi

# run
rh_require_writes
[ -n "$on" ] && [ -n "$sqlfile" ] && [ -n "$source_host" ] || rh_die "run needs --on, --sql and --source-host"
[ -r "$sqlfile" ] || rh_die "cannot read $sqlfile"
grep -q -F "[$scratch]" "$sqlfile" || rh_die "$sqlfile does not restore into [$scratch]"
# Only what `plan` writes: comments, SET NOCOUNT ON, the exact existence check, and single RESTORE
# statements into the scratch database (one statement per line, no other keyword that changes anything).
bad=$(awk -v s="$scratch" -v q="'" '
  /^--/ || /^$/ { next }
  $0 == "SET NOCOUNT ON;" { next }
  $0 == "IF DB_ID(N" q s q ") IS NOT NULL THROW 50000, " q "scratch database already exists" q ", 1;" { next }
  index($0, "RESTORE DATABASE [" s "] ") == 1 || index($0, "RESTORE LOG [" s "] ") == 1 {
    if (substr($0, length($0)) == ";" && index(substr($0, 1, length($0) - 1), ";") == 0 &&
        toupper($0) !~ /(^|[^A-Z0-9_])(DROP|ALTER|EXEC|EXECUTE|CREATE|INSERT|UPDATE|DELETE|MERGE|TRUNCATE|SHUTDOWN|KILL|GRANT|REVOKE|DENY|DBCC|RECONFIGURE|BACKUP|OPENROWSET|OPENQUERY|XP_[A-Z0-9_]*|SP_[A-Z0-9_]*)([^A-Z0-9_]|$)/) next
  }
  { print NR ": " substr($0, 1, 120) }' "$sqlfile")
[ -z "$bad" ] || rh_die "$sqlfile holds statements other than RESTORE into [$scratch] (regenerate it with plan): $(printf '%s' "$bad" | head -3 | tr '\n' ' ')"
rh_check_host "$source_host"
rh_pod_spec "$on"
exists=$(rh_sql "$RH_P_NS" "$RH_P_POD" "$RH_P_C" localhost master \
  "SET NOCOUNT ON; SELECT COUNT(*) FROM sys.databases WHERE name = N'$scratch'; SELECT DATEDIFF(MINUTE, SYSUTCDATETIME(), SYSDATETIME());") ||
  rh_die "cannot read $RH_P_NS/$RH_P_POD"
[ "$(printf '%s\n' "$exists" | sed -n 1p)" = 0 ] || rh_die "database $scratch already exists on $RH_P_POD"
[ "$(printf '%s\n' "$exists" | sed -n 2p)" = 0 ] || rh_die "$RH_P_POD is not on UTC; regenerate the plan with its offset"

rh_log "restoring $db to $stopat UTC into $scratch on $RH_P_NS/$RH_P_POD"
t0=$(date +%s)
REHEARSAL_QUERY_TIMEOUT=0 rh_sql "$RH_P_NS" "$RH_P_POD" "$RH_P_C" localhost master "$(cat "$sqlfile")" ||
  rh_die "the restore failed; $scratch may be left in RESTORING on $RH_P_POD (drop it by hand after checking)"
rh_log "restore took $(($(date +%s) - t0)) s"

count_q() { # count_q DB WHERE
  printf "SET NOCOUNT ON; IF OBJECT_ID(N'dbo.sqlop_probe', N'U') IS NOT NULL SELECT run_id, COUNT_BIG(*) FROM dbo.sqlop_probe %s GROUP BY run_id ORDER BY run_id;" "$2"
}
scratch_counts=$(rh_sql "$RH_P_NS" "$RH_P_POD" "$RH_P_C" localhost "$scratch" "$(count_q "$scratch" "")") || rh_die "cannot count rows in $scratch"
source_counts=$(rh_sql "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$source_host" "$db" \
  "$(count_q "$db" "WHERE server_ts <= CONVERT(datetime2(3), '$stopat', 126)")") || rh_die "cannot count rows in $db through $source_host"
bad=0
echo "run_id                       restored  live<=stopat  diff"
join -t'|' -a1 -a2 -e 0 -o 0,1.2,2.2 <(printf '%s\n' "$scratch_counts" | sort) <(printf '%s\n' "$source_counts" | sort) |
  while IFS='|' read -r run a b; do
    [ -n "$run" ] || continue
    d=$((a - b))
    printf '%-28s %9s %13s %5s\n' "$run" "$a" "$b" "$d"
    [ "${d#-}" -le "$tolerance" ] || exit 1
  done || bad=1
if [ "$keep" = 0 ]; then
  if rh_sql "$RH_P_NS" "$RH_P_POD" "$RH_P_C" localhost master "SET NOCOUNT ON; DROP DATABASE [$scratch];" >/dev/null; then
    rh_log "dropped $scratch"
  else
    rh_log "could not drop $scratch on $RH_P_POD; drop it by hand"
  fi
fi
if [ "$bad" = 1 ]; then echo "PITR row counts differ by more than $tolerance"; exit 1; fi
echo "PITR row counts match (within $tolerance row per run id: a row's server_ts is set just before its commit)"
