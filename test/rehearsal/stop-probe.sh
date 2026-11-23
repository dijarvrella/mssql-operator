#!/usr/bin/env bash
# DB-reading stop probe (read-only). One read every --interval-ms (1000) and the outage windows from
# it: each window runs from the first failed read to the first good read after it.
#
#   stop-probe.sh sql  --host H --db D --runner ns/pod[:c] [--run-id ID] [--query SQL] [--duration S]
#                      [--interval-ms 1000]
#       a read through the SQL host from a runner pod (default query: the first table name of the
#       database, so the database itself must be online and readable). The loop runs detached in the
#       runner, writes only to its file there and is fetched at the end (as probe-writer.sh run).
#   stop-probe.sh stop --runner ns/pod[:c] --run-id ID      stop a detached sql-mode loop early
#   stop-probe.sh http --url URL [--expect-status 200] [--expect-text TEXT] [--header-file FILE]
#                      [--duration S] [--interval-ms 1000]
#       an app request that reads the database (a login or a read API, not the site root), from this
#       machine with curl. FILE holds extra request headers (for example a session cookie), mode 0600;
#       its content is never printed. Hosts: only the dev tenants' test subdomain (curl runs here, so
#       the cluster guard could not vouch for a cluster-internal name; those are refused).
#   stop-probe.sh summary --log FILE
#
# Log lines: "<ms> OK|FAIL <code> <latency_ms> <detail>". --duration defaults to 3600 s (at most
# 21600); Ctrl-C ends it early and still prints the summary.
set -uo pipefail
RH_TOOL=stop-probe
# shellcheck source=lib/common.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

mode="${1:-}"
[ $# -eq 0 ] || shift
host="" db="" runner="" run_id="" query="" url="" expect_status=200 expect_text="" header_file="" duration="" interval=1000 log=""
while [ $# -gt 0 ]; do
  case "$1" in
    --host) rh_need_val "$@"; host=$2; shift 2 ;;
    --db) rh_need_val "$@"; db=$2; shift 2 ;;
    --runner) rh_need_val "$@"; runner=$2; shift 2 ;;
    --run-id) rh_need_val "$@"; run_id=$2; shift 2 ;;
    --query) rh_need_val "$@"; query=$2; shift 2 ;;
    --url) rh_need_val "$@"; url=$2; shift 2 ;;
    --expect-status) rh_need_val "$@"; expect_status=$2; shift 2 ;;
    --expect-text) rh_need_val "$@"; expect_text=$2; shift 2 ;;
    --header-file) rh_need_val "$@"; header_file=$2; shift 2 ;;
    --duration) rh_need_val "$@"; duration=$2; shift 2 ;;
    --interval-ms) rh_need_val "$@"; interval=$2; shift 2 ;;
    --log) rh_need_val "$@"; log=$2; shift 2 ;;
    *) rh_die "unknown argument $1" ;;
  esac
done
case "$mode" in
  sql | http | stop) ;;
  summary)
    [ -n "$log" ] && [ -r "$log" ] || rh_die "summary needs --log FILE"
    exec "$RH_PY" "$RH_LIB/analyze.py" stop --log "$log"
    ;;
  -h | --help | '') sed -n '2,22p' "$0"; exit 0 ;;
  *) rh_die "unknown mode '$mode' (sql, stop, http, summary)" ;;
esac
duration=$(rh_duration "$duration") || exit 2
rh_posint --interval-ms "$interval"
[ "$interval" -ge 200 ] || rh_die "--interval-ms below 200 is not allowed"

summary() { [ -s "$log" ] && "$RH_PY" "$RH_LIB/analyze.py" stop --log "$log"; }

if [ "$mode" = http ]; then
  [ -n "$url" ] || rh_die "--url is required"
  [[ "$url" =~ ^https?://([^/:@]+)(:[0-9]+)?(/.*)?$ ]] || rh_die "--url must be http(s)://host[:port]/path (no user info)"
  uhost=$(printf '%s' "${BASH_REMATCH[1]}" | tr '[:upper:]' '[:lower:]')
  # Only the dev tenants, which live under the company domain's "test" subdomain. curl runs on this
  # machine, so a cluster-internal name would be resolved and routed by this machine's DNS and VPN,
  # not by the guarded dev cluster: the guard proves nothing for it, so such hosts are refused.
  [[ "$uhost" =~ ^[a-z0-9]([a-z0-9-]*[a-z0-9])?\.test\.squiderp[.]net$ ]] ||
    rh_refuse "http mode accepts only <tenant>.test.<company domain> hosts (got '$uhost')"
  rh_check_deny "$uhost"
  if [ -n "$header_file" ]; then
    [ -r "$header_file" ] || rh_die "--header-file is not readable"
    [ -z "$(find "$header_file" -perm -004 2>/dev/null)" ] || rh_die "$header_file is world-readable; chmod 600 it"
  fi
  command -v curl >/dev/null || rh_die "curl not found"
  [ -n "$log" ] || log="$(rh_outdir stop)/http-$uhost-$(rh_ts).log"
  printf '# mode=http url_host=%s interval_ms=%s\n' "$uhost" "$interval" >>"$log"
  trap 'summary; exit 0' INT TERM
  end=$(($(rh_now_ms) + duration * 1000))
  rh_log "reading $uhost every $interval ms -> $log"
  next=$(rh_now_ms)
  while [ "$(rh_now_ms)" -lt "$end" ]; do
    t0=$(rh_now_ms)
    args=(-sS -o "$log.body" -w '%{http_code}' -m 3 --connect-timeout 2)
    [ -z "$header_file" ] || args+=(-H "@$header_file")
    code=$(curl "${args[@]}" "$url" 2>"$log.err") || code="curl$?"
    t1=$(rh_now_ms)
    st=FAIL detail=""
    if [ "$code" = "$expect_status" ]; then
      if [ -z "$expect_text" ] || grep -q -F -- "$expect_text" "$log.body" 2>/dev/null; then st=OK; else detail="expected text missing"; fi
    else
      detail=$(tr '\n' ' ' <"$log.err" | cut -c1-150)
    fi
    printf '%s %s %s %s %s\n' "$t0" "$st" "$code" "$((t1 - t0))" "$detail" | tee -a "$log" >/dev/null
    [ "$st" = OK ] || rh_log "FAIL $code $detail"
    next=$((next + interval))
    now=$(rh_now_ms)
    if [ "$next" -gt "$now" ]; then d=$((next - now)); sleep "$((d / 1000)).$(printf %03d $((d % 1000)))"; else next=$now; fi
  done
  rm -f "$log.body" "$log.err"
  summary
  exit 0
fi

# sql and stop modes
[ -n "$runner" ] || rh_die "--runner is required"
rh_pod_spec "$runner"
if [ "$mode" = stop ]; then
  [ -n "$run_id" ] || rh_die "stop needs --run-id"
  rh_check_name run "$run_id"
  rh_guard
  rlog="${REHEARSAL_RUNNER_TMP:-/tmp}/sqlop-stop-$run_id.log"
  rh_runner_stop "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$rlog" 20 || rh_die "the loop did not confirm its end; it still stops at its deadline"
  rh_log "stopped; the running sql-mode probe fetches its log and prints the summary"
  exit 0
fi
[ -n "$host" ] && [ -n "$db" ] || rh_die "sql mode needs --host, --db and --runner"
rh_check_name db "$db"
[ -n "$run_id" ] || run_id="$db-$(rh_ts)"
rh_check_name run "$run_id"
[ -n "$query" ] || query="SELECT TOP (1) name FROM sys.tables ORDER BY name;"
query="SET NOCOUNT ON; $query"
rh_assert_readonly "$query"
rh_guard
rh_check_host "$host"
[ -n "$log" ] || log="$(rh_outdir stop)/sql-$run_id.log"
rlog="${REHEARSAL_RUNNER_TMP:-/tmp}/sqlop-stop-$run_id.log"
printf '# mode=sql db=%s host=%s interval_ms=%s run_id=%s\n' "$db" "$host" "$interval" "$run_id" >>"$log"
end=$(($(rh_now_ms) + duration * 1000))
# In the runner (detached): $1 host $2 db $3 interval $4 end (epoch ms) $5 query.
# shellcheck disable=SC2016 # expanded in the pod
LOOP='h=$1 d=$2 iv=$3 end=$4 q=$5 next=$(now_ms)
while [ "$(now_ms)" -lt "$end" ] && ! rh_stopped; do
  t0=$(now_ms)
  o=$(sq "$h" "$d" 2 3 "|" "$q" 2>&1); rc=$?; t1=$(now_ms)
  if [ "$rc" = 0 ]; then printf "%s OK 0 %s\n" "$t0" "$((t1 - t0))" >>"$RH_RLOG"
  else printf "%s FAIL %s %s %s\n" "$t0" "$rc" "$((t1 - t0))" "$(printf "%s" "$o" | tr "\n" " " | cut -c1-150)" >>"$RH_RLOG"; fi
  next=$((next + iv)); [ "$next" -gt "$(now_ms)" ] || next=$(now_ms)
  sleep_to "$next"
done'
rh_runner_start "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$rlog" "$LOOP" "$host" "$db" "$interval" "$end" "$query" >/dev/null ||
  rh_die "could not start the read loop in $RH_P_NS/$RH_P_POD"
rh_log "reading $db through $host every $interval ms from $RH_P_NS/$RH_P_POD for $duration s -> $log"
rh_log "stop early with Ctrl-C here or: $0 stop --runner $runner --run-id $run_id"
stop_sink() { awk '$2 == "FAIL" { print "FAIL: " $0 > "/dev/stderr" }'; }
trap 'RH_INTERRUPTED=1' INT TERM
rh_runner_follow "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$rlog" $((end + 25000)) stop_sink
frc=$?
[ "$frc" = 0 ] || rh_runner_stop "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$rlog" 20 || true
tmp="$log.runner"
rh_runner_fetch "$RH_P_NS" "$RH_P_POD" "$RH_P_C" "$rlog" "$tmp" || rh_die "could not fetch $rlog from $RH_P_NS/$RH_P_POD"
cat "$tmp" >>"$log" && rm -f "$tmp"
summary
[ "$frc" != 130 ] || exit 130
