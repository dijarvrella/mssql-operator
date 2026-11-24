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
#                          [--per-write-login]                     insert loop (dev write)
#   probe-writer.sh stop   --runner ns/pod[:c] --run-id ID --db D  stop a running loop, fetch its log
#   probe-writer.sh fetch  --runner ns/pod[:c] --run-id ID --db D  copy the runner's log to the local log
#   probe-writer.sh verify --host H --db D --run-id ID [--log FILE] [--runner ns/pod[:c]]   (read-only)
#
# The runner is a pod with bash and sqlcmd in a namespace allowed to reach the host on 1433 (the
# database's probe namespace). It must not be a SQL member the test cuts or kills. The loop runs
# detached in the runner (setsid/nohup) and writes only to its log file there; nothing ties it to the
# kubectl session. It always has a deadline (--duration, default 3600 s, at most 21600 s) and also
# stops when `stop` is run (or on Ctrl-C of `run`). `run` only follows the file for display, and at
# the end fetches the runner's file as the local log (the streamed copy is <log>.stream).
# Connection: by default ONE persistent sqlcmd session per run, like an application pool: each write is
# a batch sent to the same connection, acknowledged by a RAISERROR ... WITH NOWAIT line; after an error
# or a timeout the session is closed and the next write logs in again (so a new login is paid only after
# a failure, and the first write after it measures the reconnect). --per-write-login keeps the older
# mode: a new sqlcmd process and login for every write (about 0.12 CPU-s per login on a 1-CPU SQL
# Server on Linux, measured on dev 2026-11-24: 5 writers saturated a member). The log format is the
# same in both modes; the header line records the mode.
# setup and run write to dev SQL: they refuse unless REHEARSAL_ALLOW_WRITES=yes-dev.
# Env: REHEARSAL_PROBE_LOGIN_TIMEOUT (5 s), REHEARSAL_PROBE_QUERY_TIMEOUT (30 s; a write blocked by a
# stall waits this long), REHEARSAL_RUNNER_TMP (/tmp, where the runner keeps its copy of the log).
set -uo pipefail
RH_TOOL=probe-writer
# shellcheck source=lib/common.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

cmd="${1:-}"
[ $# -eq 0 ] || shift
host="" db="" runner="" run_id="" duration="" interval=200 log="" mode=persistent
while [ $# -gt 0 ]; do
  case "$1" in
    --host) rh_need_val "$@"; host=$2; shift 2 ;;
    --db) rh_need_val "$@"; db=$2; shift 2 ;;
    --runner) rh_need_val "$@"; runner=$2; shift 2 ;;
    --run-id) rh_need_val "$@"; run_id=$2; shift 2 ;;
    --duration) rh_need_val "$@"; duration=$2; shift 2 ;;
    --interval-ms) rh_need_val "$@"; interval=$2; shift 2 ;;
    --log) rh_need_val "$@"; log=$2; shift 2 ;;
    --per-write-login) mode=per-write; shift ;;
    *) rh_die "unknown argument $1" ;;
  esac
done
case "$cmd" in
  setup | run | stop | fetch | verify) ;;
  -h | --help | '') sed -n '2,37p' "$0"; exit 0 ;;
  *) rh_die "unknown command '$cmd' (setup, run, stop, fetch, verify)" ;;
esac
[ -n "$db" ] || rh_die "--db is required"
rh_check_name db "$db"
[ "$cmd" = setup ] || { [ -n "$run_id" ] || rh_die "--run-id is required"; rh_check_name run "$run_id"; }
[ "$cmd" = fetch ] || [ "$cmd" = stop ] || [ -n "$host" ] || rh_die "--host is required"
duration=$(rh_duration "$duration") || exit 2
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
    # Not "| head -1": under pipefail, head closing the pipe early can kill the producer with SIGPIPE
    # (exit 141, "Broken pipe") depending on scheduling; awk reads everything and prints the first line.
    first=$(rh_target_list | awk 'NR == 1') || exit $?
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
    qt="${REHEARSAL_PROBE_QUERY_TIMEOUT:-30}"
    end=$(($(rh_now_ms) + duration * 1000))
    # In the runner (detached, see rh_runner_start): $1 host $2 db $3 run id $4 interval $5 end (epoch
    # ms) $6 login timeout $7 query timeout (s). A write blocked by a stall is held until it commits or
    # times out, so the gap between acknowledgements measures the stall. Each attempt is its own
    # BEGIN TRAN..COMMIT; the ACK row is selected after COMMIT. Lines go to the runner's file only.
    # shellcheck disable=SC2016 # expanded in the pod
    LOOP_PER_WRITE='h=$1 d=$2 run=$3 iv=$4 end=$5 lt=$6 qt=$7
seq=0 next=$(now_ms)
printf "# run=%s db=%s host=%s interval_ms=%s started_ms=%s end_ms=%s mode=per-write\n" "$run" "$d" "$h" "$iv" "$next" "$end" >>"$RH_RLOG"
while [ "$(now_ms)" -lt "$end" ] && ! rh_stopped; do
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
  printf "%s\n" "$line" >>"$RH_RLOG"
  next=$((next + iv)); [ "$next" -gt "$(now_ms)" ] || next=$(now_ms)
  sleep_to "$next"
done
rh_stopped && printf "# stopped by the stop file\n" >>"$RH_RLOG"'
    # Persistent mode (default): one sqlcmd session (a bash coprocess) per run. Each write is one batch on
    # that session: BEGIN TRAN..COMMIT, then RAISERROR('ACK|seq|commit_us|server') WITH NOWAIT, which
    # sqlcmd -r1 writes to stderr at once (unbuffered; result rows would be buffered). The loop reads
    # until that ACK; any other line is kept as the error text. With -b an error ends sqlcmd, so the read
    # sees EOF; a read that times out (qt + lt + 5 s) also counts as an error. Either way the session is
    # closed and the next write opens a new one. Error lines use rc 1 (error) or 124 (no answer in time).
    # shellcheck disable=SC2016 # expanded in the pod
    LOOP_PERSISTENT='h=$1 d=$2 run=$3 iv=$4 end=$5 lt=$6 qt=$7
trap "" PIPE
seq=0 next=$(now_ms) sqp="" w="" r="" opens=0
printf "# run=%s db=%s host=%s interval_ms=%s started_ms=%s end_ms=%s mode=persistent\n" "$run" "$d" "$h" "$iv" "$next" "$end" >>"$RH_RLOG"
sq_open() {
  coproc SQ { exec "$S" -U "$RH_U" -S "$h" -d "$d" -C -No -l "$lt" -t "$qt" -b -r1 -h -1 -W -w 65535 2>&1; }
  sqp=$SQ_PID; exec {w}>&"${SQ[1]}" {r}<&"${SQ[0]}"; opens=$((opens + 1))
}
sq_close() {
  [ -z "$sqp" ] || { kill "$sqp" 2>/dev/null; wait "$sqp" 2>/dev/null; }
  [ -z "$w" ] || exec {w}>&-
  [ -z "$r" ] || exec {r}<&-
  sqp="" w="" r=""
}
while [ "$(now_ms)" -lt "$end" ] && ! rh_stopped; do
  seq=$((seq + 1)); t0=$(now_ms)
  { [ -n "$sqp" ] && kill -0 "$sqp" 2>/dev/null; } || { sq_close; sq_open; }
  q="SET NOCOUNT ON; SET XACT_ABORT ON; DECLARE @t0 datetime2(7) = SYSUTCDATETIME();
BEGIN TRAN; INSERT dbo.sqlop_probe (run_id, seq, client_ms) VALUES ('"'"'$run'"'"', $seq, $t0); COMMIT;
DECLARE @m nvarchar(300) = CONCAT(N'"'"'ACK|'"'"', $seq, N'"'"'|'"'"', DATEDIFF_BIG(MICROSECOND, @t0, SYSUTCDATETIME()), N'"'"'|'"'"', CONVERT(sysname, @@SERVERNAME));
RAISERROR(@m, 0, 1) WITH NOWAIT;"
  ack="" err="" rc=1
  if printf "%s\nGO\n" "$q" >&"$w" 2>/dev/null; then
    dl=$(( $(now_ms) + (qt + lt + 5) * 1000 ))
    while :; do
      rem=$(( (dl - $(now_ms) + 999) / 1000 ))
      if [ "$rem" -le 0 ]; then rc=124; err="$err no answer in $((qt + lt + 5)) s"; break; fi
      IFS= read -r -t "$rem" l <&"$r"; x=$?
      if [ "$x" -gt 128 ]; then rc=124; err="$err no answer in $((qt + lt + 5)) s"; break; fi
      [ "$x" = 0 ] || { [ -n "$l" ] || break; }
      case "$l" in "ACK|$seq|"*) ack=${l#ACK|$seq|}; break ;; "") ;; *) err="$err $l" ;; esac
      [ "$x" = 0 ] || break
    done
  else
    err="$err session closed"
  fi
  t1=$(now_ms)
  if [ -n "$ack" ]; then
    line="A $seq $t0 $t1 ${ack%%|*} ${ack#*|}"
  else
    line="E $seq $t0 $t1 $rc $(printf "%s" "$err" | tr "\n" " " | cut -c1-200)"
    sq_close
  fi
  printf "%s\n" "$line" >>"$RH_RLOG"
  next=$((next + iv)); [ "$next" -gt "$(now_ms)" ] || next=$(now_ms)
  sleep_to "$next"
done
sq_close
printf "# sessions opened: %s\n" "$opens" >>"$RH_RLOG"
rh_stopped && printf "# stopped by the stop file\n" >>"$RH_RLOG"'
    if [ "$mode" = per-write ]; then LOOP=$LOOP_PER_WRITE; else LOOP=$LOOP_PERSISTENT; fi
    rh_runner_start "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$remote_log" "$LOOP" "$host" "$db" "$run_id" "$interval" "$end" \
      "${REHEARSAL_PROBE_LOGIN_TIMEOUT:-5}" "$qt" >/dev/null || rh_die "could not start the probe loop in $RH_P_NS/$RH_P_POD"
    rh_log "writing to $db through $host every $interval ms from $RH_P_NS/$RH_P_POD for $duration s (run $run_id, $mode connection) -> $log"
    rh_log "the loop runs detached in the runner; stop it early with Ctrl-C here or: $0 stop --runner $runner --run-id $run_id --db $db"
    probe_sink() { tee -a "$log.stream" | awk '$1 == "E" { print "error: " $0 > "/dev/stderr" }'; }
    trap 'RH_INTERRUPTED=1' INT TERM
    rh_runner_follow "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$remote_log" $((end + qt * 1000 + 20000)) probe_sink
    frc=$?
    if [ "$frc" != 0 ]; then
      rh_log "stopping the loop in $RH_P_NS/$RH_P_POD"
      rh_runner_stop "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$remote_log" $((qt + 15)) || true
    fi
    rh_runner_fetch "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$remote_log" "$log" ||
      rh_die "could not fetch $remote_log from $RH_P_NS/$RH_P_POD; retry with: $0 fetch --runner $runner --run-id $run_id --db $db"
    rh_log "log fetched from the runner -> $log; next: $0 verify --host $host --db $db --run-id $run_id"
    [ "$frc" != 130 ] || exit 130
    ;;

  stop)
    pick_runner
    rh_runner_stop "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$remote_log" $((${REHEARSAL_PROBE_QUERY_TIMEOUT:-30} + 15)) ||
      rh_die "the loop did not confirm its end; it still stops at its deadline"
    rh_runner_fetch "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$remote_log" "$log" || rh_die "cannot read $remote_log in $RH_P_NS/$RH_P_POD"
    rh_log "stopped; the runner's log -> $log"
    ;;

  fetch)
    pick_runner
    rh_runner_fetch "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$remote_log" "$log" || rh_die "cannot read $remote_log in $RH_P_NS/$RH_P_POD"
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
