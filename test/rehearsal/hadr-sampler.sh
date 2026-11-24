#!/usr/bin/env bash
# 500 ms HADR state sampler (read-only). On every SQL pod of the chosen tier(s), a loop in the pod
# runs one DMV query per interval against its own instance and streams the rows back:
# replica connected_state / role / health and, per database, synchronization state, log send queue,
# redo queue, suspension and secondary lag. One CSV per pod in the output directory; a summary at
# the end (longest disconnected / not-synchronized stretch, peak queues, sampling gaps).
#
#   hadr-sampler.sh --duration SECONDS [--interval-ms 500] [--tier old|new|all] [--pod ns/pod[:c]]...
#                   [--out DIR]
#
# The loop runs inside the pod, so a pod-level network cut (5022 or all ports) does not stop it.
# A node-level cut usually leaves the kubectl stream hanging rather than closed: when no row has
# arrived for REHEARSAL_HADR_STALE_MS (default 10 x interval, at least 15 s) the stream is killed, a
# GAP row is written and the tool reconnects. Every stream is killed at the end time plus
# REHEARSAL_HADR_GRACE_MS (10 s), so the tool ends on time; Ctrl-C stops all streams and still prints
# the summary.
# Cost: one sqlcmd process per sample per pod (about 20-40 ms of CPU).
set -uo pipefail
RH_TOOL=hadr-sampler
# shellcheck source=lib/common.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

duration="" interval=500 tier=all outdir=""
while [ $# -gt 0 ]; do
  case "$1" in
    --duration) rh_need_val "$@"; duration=$2; shift 2 ;;
    --interval-ms) rh_need_val "$@"; interval=$2; shift 2 ;;
    --tier) rh_need_val "$@"; tier=$2; shift 2 ;;
    --pod) rh_need_val "$@"; RH_TARGET_ARGS+=(--pod "$2"); shift 2 ;;
    --out) rh_need_val "$@"; outdir=$2; shift 2 ;;
    -h | --help) sed -n '2,14p' "$0"; exit 0 ;;
    *) rh_die "unknown argument $1" ;;
  esac
done
[ -n "$duration" ] || rh_die "--duration SECONDS is required"
rh_posint --duration "$duration"
rh_posint --interval-ms "$interval"
[ "$interval" -ge 200 ] || rh_die "--interval-ms below 200 is not allowed (CPU on 2-vCPU dev nodes)"
[ "${#RH_TARGET_ARGS[@]}" -gt 0 ] && [ "$tier" = all ] && tier=""
[ -z "$tier" ] || RH_TARGET_ARGS+=(--tier "$tier")

STALE_MS="${REHEARSAL_HADR_STALE_MS:-$((interval * 10 > 15000 ? interval * 10 : 15000))}"
GRACE_MS="${REHEARSAL_HADR_GRACE_MS:-10000}"
rh_posint REHEARSAL_HADR_STALE_MS "$STALE_MS"
rh_posint REHEARSAL_HADR_GRACE_MS "$GRACE_MS"

rh_guard
[ -n "$outdir" ] || outdir="$(rh_outdir hadr)/$(rh_ts)"
mkdir -p "$outdir" || rh_die "cannot create $outdir"

# One row per (group, replica, database) visible from this instance: the primary sees every
# replica, a secondary only itself. Replica rows without a database have an empty database.
Q="SET NOCOUNT ON;
SELECT ag.name, ar.replica_server_name, ars.is_local, ISNULL(ars.role_desc, ''),
       ISNULL(ars.connected_state_desc, ''), ISNULL(ars.synchronization_health_desc, ''),
       ISNULL(adc.database_name, ''), ISNULL(drs.synchronization_state_desc, ''),
       ISNULL(drs.synchronization_health_desc, ''), ISNULL(CONVERT(varchar(20), drs.log_send_queue_size), ''),
       ISNULL(CONVERT(varchar(20), drs.log_send_rate), ''), ISNULL(CONVERT(varchar(20), drs.redo_queue_size), ''),
       ISNULL(CONVERT(varchar(20), drs.redo_rate), ''), ISNULL(CONVERT(varchar(1), drs.is_suspended), ''),
       ISNULL(drs.suspend_reason_desc, ''), ISNULL(CONVERT(varchar(23), drs.last_commit_time, 126), ''),
       ISNULL(CONVERT(varchar(20), drs.secondary_lag_seconds), '')
FROM sys.dm_hadr_availability_replica_states AS ars
JOIN sys.availability_replicas AS ar ON ar.replica_id = ars.replica_id
JOIN sys.availability_groups AS ag ON ag.group_id = ars.group_id
LEFT JOIN sys.dm_hadr_database_replica_states AS drs
  ON drs.replica_id = ars.replica_id AND drs.group_id = ars.group_id
LEFT JOIN sys.availability_databases_cluster AS adc
  ON adc.group_id = drs.group_id AND adc.group_database_id = drs.group_database_id
ORDER BY ag.name, ar.replica_server_name, adc.database_name;"
rh_assert_readonly "$Q"

# In the pod: $1 end (epoch ms), $2 interval ms, $3 query. First prints "<ms>|PID|<its pid>" (the local
# side keeps it to kill this loop when it replaces the stream), then "<ms>|<row>" per row, or
# "<ms>|ERROR|<message>" when a sample fails. ONE sqlcmd session (a coprocess) serves every sample: each
# sample is a batch ending in RAISERROR('END_SAMPLE') WITH NOWAIT; sqlcmd -r1 sends that marker after the
# batch's rows, so the loop reads rows up to it. A failed or slow sample (no marker within 5 s) closes
# the session and the next sample logs in again: a login is paid once, not twice a second (a new login
# per sample cost about 0.25 CPU on a 1-CPU dev member at 500 ms, measured 2026-11-24). The loop ends at
# its end time, or as soon as a write to the stream fails (the stream is gone).
# shellcheck disable=SC2016 # expanded in the pod
LOOP='end=$1 iv=$2 q=$3 next=$(now_ms) sqp="" w="" r=""
trap "" PIPE
emit() { printf "%s\n" "$1" 2>/dev/null || { sq_close; exit 0; }; }
sq_open() {
  coproc SQ { exec "$S" -U "$RH_U" -S localhost -d master -C -No -l 2 -t 3 -b -r1 -h -1 -W -s "|" -w 65535 2>&1; }
  sqp=$SQ_PID; exec {w}>&"${SQ[1]}" {r}<&"${SQ[0]}"
}
sq_close() {
  [ -z "$sqp" ] || { kill "$sqp" 2>/dev/null; wait "$sqp" 2>/dev/null; }
  [ -z "$w" ] || exec {w}>&-
  [ -z "$r" ] || exec {r}<&-
  sqp="" w="" r=""
}
emit "$(now_ms)|PID|$$"
while [ "$(now_ms)" -lt "$end" ]; do
  t=$(now_ms) rows="" err="" done=""
  { [ -n "$sqp" ] && kill -0 "$sqp" 2>/dev/null; } || { sq_close; sq_open; }
  if printf "%s\nRAISERROR(N'"'"'END_SAMPLE'"'"', 0, 1) WITH NOWAIT;\nGO\n" "$q" >&"$w" 2>/dev/null; then
    dl=$(( $(now_ms) + 5000 ))
    while rem=$(( (dl - $(now_ms) + 999) / 1000 )); [ "$rem" -gt 0 ] && IFS= read -r -t "$rem" l <&"$r"; do
      case "$l" in END_SAMPLE) done=1; break ;; "") ;; *"|"*) rows="$rows$t|$l
" ;; *) err="$err $l" ;; esac
    done
  fi
  if [ -n "$done" ]; then
    if [ -n "$rows" ]; then emit "${rows%
}"; else emit "$t|HB"; fi
  else
    emit "$t|ERROR|$(printf "%s" "${err:-no answer in 5 s}" | tr "\n|," "   " | cut -c1-200)"
    sq_close
  fi
  next=$((next + iv)); [ "$next" -gt "$(now_ms)" ] || next=$(now_ms)
  sleep_to "$next"
done
sq_close'

HEADER="sample_ms,pod,ag,replica,is_local,role,connected_state,replica_health,database,db_sync_state,db_sync_health,log_send_queue_kb,log_send_rate_kbs,redo_queue_kb,redo_rate_kbs,is_suspended,suspend_reason,last_commit_time,secondary_lag_s"

# fsize FILE: bytes of the CSV plus its heartbeat file (a sample with no rows, e.g. an instance in no group,
# writes a heartbeat there, so an idle but answering instance is not mistaken for a hung stream).
fsize() { echo $(( $( { wc -c <"$1"; } 2>/dev/null || echo 0) + $( { wc -c <"$1.hb"; } 2>/dev/null || echo 0) )); }

# kill_loop NS POD CONTAINER FILE: end the in-pod loop of the stream just replaced (its pid came as the
# stream's first line). Killing the local kubectl does not reliably end the process in the pod: on dev,
# 2026-11-24, 89 loops of an earlier run were still running 12 h after their end time. Sent in the
# background: during a node-level cut the exec itself can hang, and the loop then ends at its end time
# or at its first failed write.
kill_loop() {
  local pid
  pid=$(cat "$4.loop-pid" 2>/dev/null) || return 0
  rm -f "$4.loop-pid"
  [[ "$pid" =~ ^[0-9]+$ ]] || return 0
  # Only if that pid is still this run's loop: its command line holds END_SAMPLE and this run's end time.
  rh_k -n "$1" exec "$2" ${3:+-c "$3"} -- sh -c "$RH_KILL_IF_MARKED" kill-if-marked "$pid" END_SAMPLE "$end" >/dev/null 2>&1 </dev/null &
}

sample_pod() { # sample_pod NS POD CONTAINER END_MS FILE
  local ns="$1" pod="$2" c="$3" end="$4" f="$5" now sp="" size last_size last_change why
  trap 'rh_kill_tree "$sp"; exit 0' TERM
  printf '%s\n' "$HEADER" >"$f"
  while :; do
    now=$(rh_now_ms)
    [ "$now" -lt "$end" ] || break
    # The stream in its own subshell, so the whole pipeline (kubectl included) can be killed.
    (rh_remote_sql "$ns" "$pod" "$c" "$LOOP" "$end" "$interval" "$Q" 2>>"$f.stderr" |
      awk -F'|' -v OFS=, -v pod="$pod" -v pidf="$f.loop-pid" -v hbf="$f.hb" '
        $2 == "PID" { print $3 > pidf; close(pidf); next }
        $2 == "HB" { print $1 >> hbf; close(hbf); next }
        $2 == "ERROR" { gsub(/,/, ";"); print $1, pod, "ERROR", $3; fflush(); next }
        NF >= 18 { r = $1 OFS pod; for (i = 2; i <= NF; i++) { gsub(/,/, ";", $i); r = r OFS $i }; print r; fflush() }' >>"$f") &
    sp=$!
    last_size=$(fsize "$f")
    last_change=$now
    why=""
    while kill -0 "$sp" 2>/dev/null; do
      sleep 0.5
      now=$(rh_now_ms)
      size=$(fsize "$f")
      if [ "$size" != "$last_size" ]; then last_size=$size; last_change=$now; fi
      if [ "$now" -ge $((end + GRACE_MS)) ]; then why="stream still open after the end time"; break; fi
      if [ $((now - last_change)) -ge "$STALE_MS" ]; then why="no rows for $((now - last_change)) ms; stream killed"; break; fi
    done
    [ -z "$why" ] || rh_kill_tree "$sp"
    wait "$sp" 2>/dev/null
    sp=""
    kill_loop "$ns" "$pod" "$c" "$f"
    now=$(rh_now_ms)
    [ "$now" -lt "$end" ] || break
    printf '%s,%s,GAP,%s; reconnecting\n' "$now" "$pod" "${why:-stream ended}" >>"$f"
    rh_log "$ns/$pod: ${why:-stream ended}; reconnecting"
    sleep 2
  done
}

end=$(($(rh_now_ms) + duration * 1000))
targets=$(rh_target_list) || exit $?
pids=()
files=()
while read -r -u 3 ns pod c; do
  f="$outdir/hadr-$pod.csv"
  files+=("$f")
  sample_pod "$ns" "$pod" "$c" "$end" "$f" &
  pids+=($!)
  rh_log "sampling $ns/$pod every ${interval} ms for ${duration} s -> $f"
done 3<<<"$targets"

# Background jobs of a script ignore SIGINT, so Ctrl-C (or TERM) is caught here: every stream is
# killed, the partial CSVs are summarised, and the loops in the pods end at END on their own.
interrupted=0
trap 'interrupted=1' INT TERM
wait "${pids[@]}"
if [ "$interrupted" = 1 ]; then
  rh_log "interrupted; stopping the streams"
  for p in "${pids[@]}"; do rh_kill_tree "$p"; done
  wait
fi
for f in "${files[@]}"; do [ -s "$f.stderr" ] || rm -f "$f.stderr"; rm -f "$f.loop-pid" "$f.hb"; done
"$RH_PY" "$RH_LIB/analyze.py" hadr --interval-ms "$interval" "${files[@]}"
rc=$?
[ "$interrupted" = 0 ] || exit 130
exit "$rc"
