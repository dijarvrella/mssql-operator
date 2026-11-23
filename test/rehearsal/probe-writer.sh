#!/usr/bin/env bash
# Probe writer: proves "writes lost = 0" for one database through one host (listener or group
# Service). Every --interval-ms (200) a loop in a runner pod inserts the next sequence number into
# dbo.sqlop_probe in its own transaction and records the outcome:
#   A <seq> <start_ms> <end_ms> <commit_us> <server>     acknowledged (COMMIT returned)
#   E <seq> <start_ms> <end_ms> <rc> <message>            failed (login, timeout, error)
# After an event, `verify` reads the ids present in the table and compares: every acknowledged id
# must be present (writes lost = 0). Ids that failed but are present are ambiguous commits, not loss.
# It also reports the longest gap between acknowledged writes (write stall), commit latency p50/p99
# (server side, includes the synchronous-commit wait), errors and the server that answered.
#
#   probe-writer.sh setup  --host H --db D                         create dbo.sqlop_probe (dev write)
#   probe-writer.sh run    --host H --db D --runner ns/pod[:c] --run-id ID [--duration S] [--interval-ms 200]
#                                                                 insert loop (dev write)
#   probe-writer.sh fetch  --runner ns/pod[:c] --run-id ID --db D  copy the runner's own copy of the log
#   probe-writer.sh verify --host H --db D --run-id ID [--log FILE] [--runner ns/pod[:c]]   (read-only)
#
# The runner is a pod with bash and sqlcmd in a namespace allowed to reach the host on 1433 (the
# database's probe namespace). It must not be a SQL member the test cuts or kills. The loop also
# writes its log to /tmp in the runner, so `fetch` recovers it if the kubectl stream breaks.
# setup and run write to dev SQL: they refuse unless REHEARSAL_ALLOW_WRITES=yes-dev.
# Env: REHEARSAL_PROBE_LOGIN_TIMEOUT (5 s), REHEARSAL_PROBE_QUERY_TIMEOUT (30 s; a write blocked by a
# stall waits this long), REHEARSAL_RUNNER_TMP (/tmp, where the runner keeps its copy of the log).
set -uo pipefail
RH_TOOL=probe-writer
# shellcheck source=lib/common.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

cmd="${1:-}"
[ $# -eq 0 ] || shift
host="" db="" runner="" run_id="" duration=0 interval=200 log=""
while [ $# -gt 0 ]; do
  case "$1" in
    --host) rh_need_val "$@"; host=$2; shift 2 ;;
    --db) rh_need_val "$@"; db=$2; shift 2 ;;
    --runner) rh_need_val "$@"; runner=$2; shift 2 ;;
    --run-id) rh_need_val "$@"; run_id=$2; shift 2 ;;
    --duration) rh_need_val "$@"; duration=$2; shift 2 ;;
    --interval-ms) rh_need_val "$@"; interval=$2; shift 2 ;;
    --log) rh_need_val "$@"; log=$2; shift 2 ;;
    *) rh_die "unknown argument $1" ;;
  esac
done
case "$cmd" in
  setup | run | fetch | verify) ;;
  -h | --help | '') sed -n '2,27p' "$0"; exit 0 ;;
  *) rh_die "unknown command '$cmd' (setup, run, fetch, verify)" ;;
esac
[ -n "$db" ] || rh_die "--db is required"
rh_check_name db "$db"
[ "$cmd" = setup ] || { [ -n "$run_id" ] || rh_die "--run-id is required"; rh_check_name run "$run_id"; }
[ "$cmd" = fetch ] || [ -n "$host" ] || rh_die "--host is required"
[ "$duration" = 0 ] || rh_posint --duration "$duration"
rh_posint --interval-ms "$interval"
[ "$interval" -ge 100 ] || rh_die "--interval-ms below 100 is not allowed"

rh_guard
[ -z "$host" ] || rh_check_host "$host"
outdir=$(rh_outdir "probe/$run_id")
[ -n "$log" ] || log="$outdir/$db.log"
remote_log="${REHEARSAL_RUNNER_TMP:-/tmp}/sqlop-probe-$run_id-$db.log"

pick_runner() { # the runner pod, or for read-only use the first old-tier SQL pod
  if [ -n "$runner" ]; then
    rh_pod_spec "$runner"
  elif [ "$cmd" = verify ] || [ "$cmd" = setup ]; then
    local first
    first=$(rh_target_list | head -1) || exit $?
    read -r RH_P_NS RH_P_POD RH_P_C <<<"$first"
  else
    rh_die "--runner ns/pod[:container] is required"
  fi
}

TABLE_SQL="SET NOCOUNT ON;
IF OBJECT_ID(N'dbo.sqlop_probe', N'U') IS NULL
CREATE TABLE dbo.sqlop_probe (
  run_id    varchar(64)  NOT NULL,
  seq       bigint       NOT NULL,
  client_ms bigint       NOT NULL,
  server_ts datetime2(3) NOT NULL CONSTRAINT DF_sqlop_probe_ts DEFAULT SYSUTCDATETIME(),
  served_by sysname      NOT NULL CONSTRAINT DF_sqlop_probe_srv DEFAULT CONVERT(sysname, @@SERVERNAME),
  CONSTRAINT PK_sqlop_probe PRIMARY KEY CLUSTERED (run_id, seq)
);
SELECT 'table ready', COUNT_BIG(*) FROM dbo.sqlop_probe;"

case "$cmd" in
  setup)
    rh_require_writes
    pick_runner
    rh_sql "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$host" "$db" "$TABLE_SQL" || rh_die "setup failed"
    ;;

  run)
    rh_require_writes
    pick_runner
    [ ! -e "$log" ] || rh_die "$log exists; pick a new --run-id"
    end=0
    [ "$duration" = 0 ] || end=$(($(rh_now_ms) + duration * 1000))
    # In the runner: $1 host $2 db $3 run id $4 interval $5 end (0 = until stopped) $6 remote log
    # $7 login timeout $8 query timeout (s). A write blocked by a stall is held until it commits or
    # times out, so the gap between acknowledgements measures the stall.
    # Statement per attempt: its own BEGIN TRAN..COMMIT; the ACK row is selected after COMMIT.
    # shellcheck disable=SC2016 # expanded in the pod
    LOOP='h=$1 d=$2 run=$3 iv=$4 end=$5 rlog=$6 lt=$7 qt=$8
[ ! -e "$rlog" ] || { echo "rehearsal: $rlog exists in the runner" >&2; exit 96; }
seq=0 next=$(now_ms)
printf "# run=%s db=%s host=%s interval_ms=%s started_ms=%s\n" "$run" "$d" "$h" "$iv" "$next" | tee -a "$rlog"
while [ "$end" = 0 ] || [ "$(now_ms)" -lt "$end" ]; do
  seq=$((seq + 1)); t0=$(now_ms)
  q="SET NOCOUNT ON; SET XACT_ABORT ON; DECLARE @t0 datetime2(7) = SYSUTCDATETIME();
BEGIN TRAN; INSERT dbo.sqlop_probe (run_id, seq, client_ms) VALUES ('"'"'$run'"'"', $seq, $t0); COMMIT;
SELECT '"'"'ACK'"'"', DATEDIFF_BIG(MICROSECOND, @t0, SYSUTCDATETIME()), CONVERT(sysname, @@SERVERNAME);"
  o=$(sq "$h" "$d" "$lt" "$qt" "|" "$q" 2>&1); rc=$?; t1=$(now_ms)
  a=$(printf "%s\n" "$o" | awk -F"|" "\$1 == \"ACK\" {print \$2, \$3; exit}")
  if [ "$rc" = 0 ] && [ -n "$a" ]; then
    line="A $seq $t0 $t1 $a"
  else
    line="E $seq $t0 $t1 $rc $(printf "%s" "$o" | tr "\n" " " | cut -c1-200)"
  fi
  printf "%s\n" "$line" >>"$rlog"; printf "%s\n" "$line"
  next=$((next + iv)); [ "$next" -gt "$(now_ms)" ] || next=$(now_ms)
  sleep_to "$next"
done'
    rh_log "writing to $db through $host every $interval ms from $RH_P_NS/$RH_P_POD (run $run_id) -> $log"
    rh_log "stop with Ctrl-C; then: $0 verify --host $host --db $db --run-id $run_id"
    rh_remote_sql "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$LOOP" "$host" "$db" "$run_id" "$interval" "$end" "$remote_log" \
      "${REHEARSAL_PROBE_LOGIN_TIMEOUT:-5}" "${REHEARSAL_PROBE_QUERY_TIMEOUT:-30}" |
      tee -a "$log" | awk '$1 == "E" { print "error: " $0 > "/dev/stderr" }'
    ;;

  fetch)
    pick_runner
    tmp="$log.fetch"
    rh_k_stream -n "$RH_P_NS" exec "$RH_P_POD" ${RH_P_C:+-c "$RH_P_C"} -- cat "$remote_log" >"$tmp" ||
      rh_die "cannot read $remote_log in $RH_P_NS/$RH_P_POD"
    [ ! -e "$log" ] || mv "$log" "$log.stream"
    mv "$tmp" "$log"
    rh_log "fetched the runner's log -> $log (the streamed copy, if any, is $log.stream)"
    ;;

  verify)
    pick_runner
    [ -r "$log" ] || rh_die "no log $log (use --log, or fetch it from the runner)"
    present="$outdir/$db.present"
    q="SET NOCOUNT ON; SELECT seq FROM dbo.sqlop_probe WHERE run_id = '$run_id' ORDER BY seq;"
    rh_assert_readonly "$q"
    REHEARSAL_QUERY_TIMEOUT=300 rh_sql "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$host" "$db" "$q" >"$present" ||
      rh_die "cannot read dbo.sqlop_probe of $db through $host"
    "$RH_PY" "$RH_LIB/analyze.py" probe --log "$log" --present "$present" --db "$db" --run "$run_id" \
      --json "$outdir/$db.summary.json"
    ;;
esac
