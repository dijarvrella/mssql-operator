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
# The loop runs inside the pod, so a pod-level network cut (5022 or all ports) does not stop it;
# a node-level cut drops the kubectl stream. The tool then reconnects and writes a GAP row.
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

# In the pod: $1 end (epoch ms), $2 interval ms, $3 query. Prints "<ms>|<row>" per row, or
# "<ms>|ERROR|<message>" when a sample fails. Timeouts keep a hung instance from stopping the loop.
# shellcheck disable=SC2016 # expanded in the pod
LOOP='end=$1 iv=$2 q=$3 next=$(now_ms)
while [ "$(now_ms)" -lt "$end" ]; do
  t=$(now_ms)
  if o=$(sq localhost master 2 3 "|" "$q" 2>&1); then
    printf "%s\n" "$o" | while IFS= read -r l; do [ -n "$l" ] && printf "%s|%s\n" "$t" "$l"; done
  else
    printf "%s|ERROR|%s\n" "$t" "$(printf "%s" "$o" | tr "\n|," "   " | cut -c1-200)"
  fi
  next=$((next + iv)); [ "$next" -gt "$(now_ms)" ] || next=$(now_ms)
  sleep_to "$next"
done'

HEADER="sample_ms,pod,ag,replica,is_local,role,connected_state,replica_health,database,db_sync_state,db_sync_health,log_send_queue_kb,log_send_rate_kbs,redo_queue_kb,redo_rate_kbs,is_suspended,suspend_reason,last_commit_time,secondary_lag_s"

sample_pod() { # sample_pod NS POD CONTAINER END_MS FILE
  local ns="$1" pod="$2" c="$3" end="$4" f="$5" now
  printf '%s\n' "$HEADER" >"$f"
  while :; do
    now=$(rh_now_ms)
    [ "$now" -lt "$end" ] || break
    rh_remote_sql "$ns" "$pod" "$c" "$LOOP" "$end" "$interval" "$Q" 2>>"$f.stderr" |
      awk -F'|' -v OFS=, -v pod="$pod" '
        $2 == "ERROR" { gsub(/,/, ";"); print $1, pod, "ERROR", $3; next }
        NF >= 18 { r = $1 OFS pod; for (i = 2; i <= NF; i++) { gsub(/,/, ";", $i); r = r OFS $i }; print r; fflush() }' >>"$f"
    now=$(rh_now_ms)
    [ "$now" -lt "$end" ] || break
    printf '%s,%s,GAP,stream ended; reconnecting\n' "$now" "$pod" >>"$f"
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

# Ctrl-C reaches every process of the foreground group; the loops in the pods end at END on their own.
wait "${pids[@]}"
for f in "${files[@]}"; do [ -s "$f.stderr" ] || rm -f "$f.stderr"; done
"$RH_PY" "$RH_LIB/analyze.py" hadr --interval-ms "$interval" "${files[@]}"
