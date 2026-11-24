#!/usr/bin/env bash
# Old-operator watcher (read-only). For the duration, follows the old OMS_AG operator
# (namespace sql-on-k8s-operator-system, control-plane=controller-manager) and records:
#   state.csv   every --interval s: pod, ready, restart count, last termination reason/time,
#               memory and CPU (kubectl top; empty when metrics are unavailable)
#   ag.csv      the oms-ag resource's primaryReplica and its Failover condition, one row per change
#   log.txt     the operator's log lines with timestamps, the "Reconciling ..." lines left out;
#               a line that mentions a password is replaced by a marker
#   actions.csv the log lines classified: re-seat, endpoint restart (and deferred), failover,
#               OFFLINE/RESOLVING, join/role, primary NotReady, error, other
# and prints counts per action with the first and last time, restarts and peak memory.
#
#   oldop-watch.sh --duration SECONDS [--interval 5] [--out DIR]
# Env: REHEARSAL_OLDOP_NS (sql-on-k8s-operator-system), REHEARSAL_OLDOP_SELECTOR
#      (control-plane=controller-manager), REHEARSAL_OLD_NS (sql-ag), REHEARSAL_OLD_AG (oms-ag).
set -uo pipefail
RH_TOOL=oldop-watch
# shellcheck source=lib/common.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

duration="" interval=5 outdir=""
while [ $# -gt 0 ]; do
  case "$1" in
    --duration) rh_need_val "$@"; duration=$2; shift 2 ;;
    --interval) rh_need_val "$@"; interval=$2; shift 2 ;;
    --out) rh_need_val "$@"; outdir=$2; shift 2 ;;
    -h | --help) sed -n '2,17p' "$0"; exit 0 ;;
    *) rh_die "unknown argument $1" ;;
  esac
done
[ -n "$duration" ] || rh_die "--duration SECONDS is required"
rh_posint --duration "$duration"
rh_posint --interval "$interval"
NS="${REHEARSAL_OLDOP_NS:-sql-on-k8s-operator-system}"
SEL="${REHEARSAL_OLDOP_SELECTOR:-control-plane=controller-manager}"
AG="${REHEARSAL_OLD_AG:-oms-ag}"

rh_guard
[ -n "$outdir" ] || outdir="$(rh_outdir oldop)/$(rh_ts)"
mkdir -p "$outdir" || rh_die "cannot create $outdir"

# The old operator's resource kind, by plural name in its own (not our) API group; resolved
# from the cluster so this file does not name the old group.
AG_RES=$(rh_k api-resources -o name 2>/dev/null | grep -E '^sqlserveravailabilitygroups\.' | grep -v 'digitaldisruptors' | awk 'NR == 1')
[ -n "$AG_RES" ] || rh_log "the old operator's availability group resource is not served; ag.csv stays empty"

start_s=$(date +%s)
end_s=$((start_s + duration))

follow_logs() { # reconnects (same pod after a broken stream, new pod after a restart) until the end
  local pod since kp last
  local -a sincearg
  [ "$RH_GUARD_DONE" = 1 ] || rh_die "internal: log stream before the guard"
  : >>"$outdir/log.txt"
  while [ "$(date +%s)" -lt "$end_s" ]; do
    pod=$(rh_k -n "$NS" get pods -l "$SEL" --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
    if [ -z "$pod" ]; then
      printf '%s [watcher] no running operator pod\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >>"$outdir/log.txt"
      sleep 2
      continue
    fi
    # A pod seen before: go on from its last captured line (--since-time has second precision on the
    # API side, so lines already captured are dropped by the awk below). A new pod: from the start.
    last=$(awk -v p="[pod/$pod]" '$2 == p { t = $1 } END { print t }' "$outdir/log.txt")
    if [ -n "$last" ]; then
      sincearg=(--since-time="$last")
    else
      since=$(($(date +%s) - start_s + 1))
      sincearg=(--since="${since}s")
    fi
    # kubectl itself in the background (not a function: a subshell would survive the kill);
    # the guard ran above (rh_guard), and the kubeconfig and context are the guarded ones.
    kubectl --kubeconfig "$RH_KUBECONFIG" --context "$RH_CONTEXT" -n "$NS" logs -f "$pod" --all-containers \
      --timestamps "${sincearg[@]}" > >(awk -v pod="[pod/$pod]" -v seenf="$outdir/log.txt" '
        BEGIN { while ((getline l < seenf) > 0) seen[l] = 1; close(seenf) }
        /Reconciling SQLServerAvailabilityGroup/ { next }
        # Only log lines: kubectl --timestamps puts an RFC 3339 time first; anything else (a kubectl or
        # stream message) is not an operator line and was counted as one before (stderr went here too).
        $1 !~ /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9]/ { next }
        { ts = $1; line = substr($0, length($1) + 2)
          if (tolower(line) ~ /passw|pwd=/) line = "[line withheld: it mentions a password]"
          out = ts " " pod " " line
          if (out in seen) next
          seen[out] = 1; print out; fflush() }' >>"$outdir/log.txt") 2>>"$outdir/stream.stderr" &
    kp=$!
    while kill -0 "$kp" 2>/dev/null && [ "$(date +%s)" -lt "$end_s" ]; do sleep 1; done
    kill "$kp" 2>/dev/null
    wait "$kp" 2>/dev/null
    sleep 1
  done
}

poll_state() {
  local now pods top last_ag="" ag
  printf 'ts,pod,ready,restarts,last_reason,last_finished,mem_mi,cpu_m\n' >"$outdir/state.csv"
  printf 'ts,primary,failover_status,failover_reason,failover_time,phase\n' >"$outdir/ag.csv"
  while [ "$(date +%s)" -lt "$end_s" ]; do
    now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    pods=$(rh_k -n "$NS" get pods -l "$SEL" -o jsonpath='{range .items[*]}{.metadata.name}{","}{.status.containerStatuses[0].ready}{","}{.status.containerStatuses[0].restartCount}{","}{.status.containerStatuses[0].lastState.terminated.reason}{","}{.status.containerStatuses[0].lastState.terminated.finishedAt}{"\n"}{end}' 2>/dev/null)
    top=$(rh_k -n "$NS" top pod -l "$SEL" --no-headers 2>/dev/null)
    printf '%s\n' "$pods" | awk -F, -v ts="$now" -v top="$top" '
      BEGIN { n = split(top, L, "\n"); for (i = 1; i <= n; i++) { split(L[i], f, " "); cpu[f[1]] = f[2]; mem[f[1]] = f[3] } }
      NF >= 3 { c = cpu[$1]; m = mem[$1]; sub(/m$/, "", c); sub(/Mi$/, "", m); print ts, $1, $2, $3, $4, $5, m, c }' OFS=, >>"$outdir/state.csv"
    if [ -n "$AG_RES" ]; then
      ag=$(rh_k -n "$RH_OLD_NS" get "$AG_RES" "$AG" -o jsonpath='{.status.primaryReplica}{","}{range .status.conditions[?(@.type=="Failover")]}{.status}{","}{.reason}{","}{.lastTransitionTime}{end}{","}{.status.phase}' 2>/dev/null)
      if [ -n "$ag" ] && [ "$ag" != "$last_ag" ]; then
        printf '%s,%s\n' "$now" "$ag" >>"$outdir/ag.csv"
        [ -z "$last_ag" ] || rh_log "AG resource changed: $ag"
        last_ag=$ag
      fi
    fi
    sleep "$interval"
  done
}

rh_log "watching $NS ($SEL) for $duration s -> $outdir"
follow_logs &
lp=$!
poll_state &
pp=$!
wait "$lp" "$pp"
"$RH_PY" "$RH_LIB/analyze.py" oldop --log "$outdir/log.txt" --state "$outdir/state.csv" --out "$outdir/actions.csv"
echo "AG resource (primary, Failover condition):"
sed 1d "$outdir/ag.csv" | sed 's/^/  /'
