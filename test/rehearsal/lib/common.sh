#!/usr/bin/env bash
# shellcheck shell=bash
# Shared guard and helpers of the SQLOP-18 rehearsal tools (test/rehearsal). Sourced, never run.
#
# Safety model (README.md, "Guards"):
#  - kubectl is only ever called through rh_k / rh_k_stream, with an explicit --kubeconfig and
#    --context, and only after rh_guard passed. The current context is never used or changed.
#  - The only context accepted is kubernetes-admin@oms-dev-us-east-va. The kubeconfig must hold exactly
#    that one cluster, its API server must not be on ../devcluster/deny-servers.sha256, and the live
#    kube-system UID must be on lib/allow-clusters.sha256 and not on the deny list. Production uses the
#    same in-cluster SQL names as dev, so host names alone prove nothing; the cluster identity does.
#  - SQL hosts are also checked against lib/deny-hosts.txt and must be cluster-internal names.
#  - Passwords travel only through a pipe into `kubectl exec -i` (first stdin line), never in argv,
#    never on screen, never in a file the tools write.
#  - Tools that write to SQL refuse unless REHEARSAL_ALLOW_WRITES=yes-dev.

[ "${BASH_VERSINFO[0]:-0}" -ge 5 ] || { [ "${BASH_VERSINFO[0]:-0}" -eq 4 ] && [ "${BASH_VERSINFO[1]:-0}" -ge 4 ]; } ||
  { echo "rehearsal tools need bash 4.4 or newer" >&2; exit 2; }

RH_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
RH_LIB="$RH_DIR/lib"
RH_ALLOWED_CONTEXT='kubernetes-admin@oms-dev-us-east-va'
RH_KUBECONFIG="${REHEARSAL_KUBECONFIG:-$HOME/.kube/oms-dev-us-east-va.yaml}"
RH_CONTEXT="${REHEARSAL_CONTEXT:-$RH_ALLOWED_CONTEXT}"
RH_DENY_SERVERS="$RH_DIR/../devcluster/deny-servers.sha256"
RH_ALLOW_CLUSTERS="$RH_LIB/allow-clusters.sha256"
RH_DENY_HOSTS="$RH_LIB/deny-hosts.txt"
RH_NAME_PATTERN='oms-prod|prod-us-east'
RH_OLD_NS="${REHEARSAL_OLD_NS:-sql-ag}"
RH_OLD_SELECTOR="${REHEARSAL_OLD_SELECTOR:-app=oms-ag}"
RH_NEW_NS="${REHEARSAL_NEW_NS:-sqlop}"
RH_NEW_SELECTOR="${REHEARSAL_NEW_SELECTOR:-sqlop.digitaldisruptors.tech/role=sql}"
RH_SQL_CONTAINER="${REHEARSAL_SQL_CONTAINER:-mssql}"
RH_GUARD_DONE=0
RH_PY="${REHEARSAL_PYTHON:-python3}"

rh_log() { printf '%s %s: %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${RH_TOOL:-rehearsal}" "$*" >&2; }
rh_die() { printf '%s: %s\n' "${RH_TOOL:-rehearsal}" "$*" >&2; exit 2; }
rh_refuse() { printf 'REFUSED (%s): %s\n' "${RH_TOOL:-rehearsal}" "$*" >&2; exit 90; }

rh_sha() { # sha256 of a string, GNU or BSD tools
  local h
  h=$(printf '%s' "$1" | sha256sum 2>/dev/null | awk '{print $1}' || true)
  [ -n "$h" ] || h=$(printf '%s' "$1" | shasum -a 256 | awk '{print $1}')
  printf '%s' "$h"
}

rh_now_ms() { # epoch milliseconds (GNU date, else python)
  local t
  t=$(date +%s%3N 2>/dev/null || true)
  case "$t" in *N | '') "$RH_PY" -c 'import time; print(int(time.time()*1000))' ;; *) printf '%s\n' "$t" ;; esac
}

# The guard. Every tool that talks to the cluster calls it once, before anything else.
rh_guard() {
  local kc="$RH_KUBECONFIG" ctx="$RH_CONTEXT"
  [ "$ctx" = "$RH_ALLOWED_CONTEXT" ] || rh_refuse "context '$ctx' is not $RH_ALLOWED_CONTEXT (the only context these tools accept)"
  [ -r "$kc" ] || rh_refuse "kubeconfig $kc is not readable (set REHEARSAL_KUBECONFIG to the dev-only file)"
  [ -r "$RH_DENY_SERVERS" ] || rh_refuse "deny list $RH_DENY_SERVERS is missing"
  [ -r "$RH_ALLOW_CLUSTERS" ] || rh_refuse "allow list $RH_ALLOW_CLUSTERS is missing"
  command -v kubectl >/dev/null || rh_refuse "kubectl not found"
  local clusters contexts n cluster server norm host
  clusters=$(kubectl --kubeconfig "$kc" config view -o jsonpath='{range .clusters[*]}{.name}{"\t"}{.cluster.server}{"\n"}{end}' 2>/dev/null) ||
    rh_refuse "cannot read kubeconfig $kc"
  contexts=$(kubectl --kubeconfig "$kc" config view -o jsonpath='{range .contexts[*]}{.name}{"\t"}{.context.cluster}{"\n"}{end}' 2>/dev/null) ||
    rh_refuse "cannot read kubeconfig $kc"
  n=$(printf '%s\n' "$clusters" | grep -c . || true)
  [ "$n" = 1 ] || rh_refuse "kubeconfig $kc holds $n clusters; it must hold only the dev cluster"
  if printf '%s\n%s\n' "$clusters" "$contexts" | cut -f1 | tr '[:upper:]' '[:lower:]' | grep -E -q "$RH_NAME_PATTERN"; then
    rh_refuse "kubeconfig $kc has a context or cluster with a production name"
  fi
  cluster=$(printf '%s\n' "$contexts" | awk -F'\t' -v c="$ctx" '$1 == c {print $2}')
  [ -n "$cluster" ] || rh_refuse "context '$ctx' is not in $kc"
  server=$(printf '%s\n' "$clusters" | awk -F'\t' -v c="$cluster" '$1 == c {print $2}')
  [ -n "$server" ] || rh_refuse "no server for cluster '$cluster'"
  norm=$(printf '%s' "$server" | tr '[:upper:]' '[:lower:]' | sed 's#/*$##')
  host=$(printf '%s' "$norm" | sed -E 's#^[a-z]+://##; s#:[0-9]+$##')
  if grep -E -q "^(url $(rh_sha "$norm")|host $(rh_sha "$host"))\$" "$RH_DENY_SERVERS"; then
    rh_refuse "the API server of '$ctx' is on the deny list"
  fi
  local uid h
  uid=$(kubectl --kubeconfig "$kc" --context "$ctx" --request-timeout=20s get namespace kube-system -o jsonpath='{.metadata.uid}' 2>/dev/null) ||
    rh_refuse "cannot read namespace kube-system of '$ctx'"
  [ -n "$uid" ] || rh_refuse "empty kube-system UID"
  h=$(rh_sha "$uid")
  if grep -q "^uid $h\$" "$RH_DENY_SERVERS"; then
    rh_refuse "the cluster's kube-system UID is on the deny list (production)"
  fi
  grep -q "^uid $h\$" "$RH_ALLOW_CLUSTERS" ||
    rh_refuse "the cluster's kube-system UID is not on $RH_ALLOW_CLUSTERS (not the dev cluster)"
  RH_GUARD_DONE=1
  rh_log "guard ok: context $ctx, cluster UID on the dev allow list"
}

rh_k() { # kubectl for short calls (20 s request timeout)
  [ "$RH_GUARD_DONE" = 1 ] || rh_die "internal: kubectl before the guard"
  kubectl --kubeconfig "$RH_KUBECONFIG" --context "$RH_CONTEXT" --request-timeout="${RH_REQUEST_TIMEOUT:-20s}" "$@"
}
rh_k_stream() { # kubectl for streams (exec, logs -f): no request timeout, the caller bounds the time
  [ "$RH_GUARD_DONE" = 1 ] || rh_die "internal: kubectl before the guard"
  kubectl --kubeconfig "$RH_KUBECONFIG" --context "$RH_CONTEXT" "$@"
}

rh_require_writes() {
  [ "${REHEARSAL_ALLOW_WRITES:-}" = yes-dev ] ||
    rh_refuse "this step writes to dev SQL; it runs only with REHEARSAL_ALLOW_WRITES=yes-dev, set after the owner's go for the phase"
}

# rh_check_deny HOST: refuse a host (lower case, no port) on lib/deny-hosts.txt.
rh_check_deny() {
  local re
  [ -r "$RH_DENY_HOSTS" ] || rh_refuse "host deny list $RH_DENY_HOSTS is missing"
  while IFS= read -r re; do
    case "$re" in '' | '#'*) continue ;; esac
    if printf '%s\n' "$1" | grep -E -q -- "$re"; then rh_refuse "host '$1' matches the deny list ($re)"; fi
  done <"$RH_DENY_HOSTS"
}

# rh_check_host HOST: refuse deny-listed hosts and anything that is not a cluster-internal name.
rh_check_host() {
  local h
  h=$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]' | sed -E 's#^tcp:##; s#,[0-9]+$##; s#:[0-9]+$##')
  [ -n "$h" ] || rh_refuse "empty SQL host"
  rh_check_deny "$h"
  local label='[a-z0-9]([a-z0-9-]*[a-z0-9])?'
  if [[ "$h" =~ ^(localhost|127\.0\.0\.1)$ ]] ||
    [[ "$h" =~ ^10\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}$ ]] ||
    [[ "$h" =~ ^$label$ ]] ||
    [[ "$h" =~ ^$label(\.$label)+\.svc(\.cluster\.local)?$ ]]; then
    return 0
  fi
  # service.namespace: only when the second label is a namespace of the (guarded) dev cluster
  if [[ "$h" =~ ^$label\.$label$ ]] && [ "$RH_GUARD_DONE" = 1 ] &&
    rh_k get namespace "${h#*.}" -o name >/dev/null 2>&1; then
    return 0
  fi
  rh_refuse "host '$h' is not a cluster-internal name (service[.namespace[.svc[.cluster.local]]], pod.service.namespace.svc..., 10.x address or localhost)"
}

rh_check_name() { # rh_check_name KIND VALUE: database / run id / table names used inside SQL text
  case "$1" in
    db) [[ "$2" =~ ^[A-Za-z0-9_-]{1,128}$ ]] || rh_die "database name '$2' has characters these tools do not accept" ;;
    run) [[ "$2" =~ ^[A-Za-z0-9_.-]{1,64}$ ]] || rh_die "run id '$2' must match [A-Za-z0-9_.-]{1,64}" ;;
    *) rh_die "internal: unknown name kind $1" ;;
  esac
}

# rh_assert_readonly SQL: the read-only tools check their own statements before sending them.
rh_assert_readonly() {
  local w
  w=$(printf '%s\n' "$1" | grep -o -i -w -E 'insert|update|delete|merge|alter|create|drop|truncate|exec|execute|backup|restore|kill|grant|revoke|deny|dbcc|shutdown|reconfigure|into|waitfor' | head -1 || true)
  [ -z "$w" ] || rh_die "internal: a read-only tool was about to send '$w'"
}

# The first stdin line sent to the remote bootstrap: "E:<env var in the pod>" or "P:<password>".
rh_cred_line() {
  local mode="${REHEARSAL_SQL_AUTH:-pod-env}" p="" f s ns name key
  case "$mode" in
    pod-env)
      s="${REHEARSAL_SQL_PASSWORD_ENV:-MSSQL_SA_PASSWORD}"
      [[ "$s" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || rh_die "REHEARSAL_SQL_PASSWORD_ENV is not a variable name"
      printf 'E:%s\n' "$s"
      return 0
      ;;
    file)
      f="${REHEARSAL_SQL_PASSWORD_FILE:-}"
      [ -n "$f" ] && [ -r "$f" ] || rh_die "REHEARSAL_SQL_PASSWORD_FILE is not a readable file"
      if [ -n "$(find "$f" -perm -004 2>/dev/null)" ]; then rh_die "$f is world-readable; chmod 600 it"; fi
      IFS= read -r p <"$f" || true
      ;;
    env) p="${REHEARSAL_SQL_PASSWORD:-}" ;;
    secret)
      s="${REHEARSAL_SQL_PASSWORD_SECRET:-}"
      IFS=/ read -r ns name key <<<"$s"
      [ -n "$ns" ] && [ -n "$name" ] && [ -n "$key" ] || rh_die "REHEARSAL_SQL_PASSWORD_SECRET must be namespace/secret/key"
      [[ "$key" =~ ^[A-Za-z0-9_.-]+$ ]] || rh_die "secret key has unexpected characters"
      p=$(rh_k -n "$ns" get secret "$name" -o "jsonpath={.data.$key}" | base64 -d 2>/dev/null) || rh_die "cannot read the password from secret $ns/$name"
      ;;
    *) rh_die "REHEARSAL_SQL_AUTH must be pod-env, file, env or secret" ;;
  esac
  [ -n "$p" ] || rh_die "empty SQL password ($mode)"
  printf 'P:%s\n' "$p"
}

# Remote bootstrap: reads the credential line, then the script, from stdin; runs the script with
# SQLCMDPASSWORD in its environment (sqlcmd reads it; it never appears in argv).
# shellcheck disable=SC2016 # expanded in the pod, not here
RH_BOOT='IFS= read -r l || exit 97
case $l in
  P:*) SQLCMDPASSWORD=${l#P:} ;;
  E:*) n=${l#E:}; case $n in *[!A-Za-z0-9_]* | "") exit 97 ;; esac; SQLCMDPASSWORD=${!n:-} ;;
  *) exit 97 ;;
esac
unset l n
[ -n "$SQLCMDPASSWORD" ] || { echo "rehearsal: no SQL password available in the pod" >&2; exit 97; }
export SQLCMDPASSWORD
s=$(cat)
exec bash -c "$s" "$@"'

# RH_KILL_IF_MARKED: a POSIX sh snippet, args PID MARKER1 MARKER2: TERM PID only when its command line
# still contains both markers (the loop's own text and its run token). A PID remembered from an old stream
# can have been reused by another process of the same user in the SQL container (worst case sqlservr);
# then nothing is sent. /proc first (Linux), else ps (other systems, the offline test on macOS).
# shellcheck disable=SC2016,SC2034 # expanded where it runs; used by hadr-sampler.sh
RH_KILL_IF_MARKED='p=$1 m1=$2 m2=$3
case "$p" in "" | *[!0-9]*) exit 0 ;; esac
c=$(tr "\000" " " <"/proc/$p/cmdline" 2>/dev/null) || c=""
[ -n "$c" ] || c=$(ps -ww -p "$p" -o args= 2>/dev/null) || c=""
case "$c" in *"$m1"*) ;; *) echo "not ours: pid $p"; exit 0 ;; esac
case "$c" in *"$m2"*) ;; *) echo "not ours: pid $p"; exit 0 ;; esac
kill "$p" 2>/dev/null && echo "killed $p"'

# rh_remote NS POD CONTAINER SCRIPT_TEXT NAME ARGS...: run SCRIPT_TEXT with bash in the pod.
rh_remote() {
  local ns="$1" pod="$2" c="$3" script="$4"
  shift 4
  local cred
  cred=$(rh_cred_line) || exit $?
  { printf '%s\n' "$cred"; printf '%s\n' "$script"; } |
    rh_k_stream -n "$ns" exec -i "$pod" ${c:+-c "$c"} -- bash -c "$RH_BOOT" rh-boot "$@"
}

# Shell functions every remote script starts with (in the pod; see rh_remote):
#   sq HOST DB LOGIN_TIMEOUT QUERY_TIMEOUT SEP QUERY  one sqlcmd call, rows only, no headers
#   now_ms                                             epoch milliseconds in the pod
#   sleep_to MS                                        sleep until epoch-ms MS (no-op when past)
# The SQL user is the remote script's $1 (rh_remote passes it first), the password is in
# SQLCMDPASSWORD (set by RH_BOOT).
# shellcheck disable=SC2016 # expanded in the pod
RH_REMOTE_PRE='RH_U=$1; shift
S=/opt/mssql-tools18/bin/sqlcmd; [ -x "$S" ] || S=$(command -v sqlcmd) || { echo "rehearsal: no sqlcmd in the pod" >&2; exit 98; }
sq() { "$S" -U "$RH_U" -S "$1" -d "$2" -C -No -l "$3" -t "$4" -b -h -1 -W -s "$5" -w 65535 -Q "$6"; }
now_ms() { date +%s%3N; }
sleep_to() { local d=$(( $1 - $(now_ms) )); [ "$d" -gt 0 ] || return 0; sleep "$((d / 1000)).$(printf %03d $((d % 1000)))"; }
'

# rh_remote_sql NS POD CONTAINER SCRIPT ARGS...: rh_remote with RH_REMOTE_PRE in front and the SQL
# user as the remote script's first argument.
rh_remote_sql() {
  local ns="$1" pod="$2" c="$3" script="$4"
  shift 4
  rh_remote "$ns" "$pod" "$c" "$RH_REMOTE_PRE$script" rh-remote "${REHEARSAL_SQL_USER:-sa}" "$@"
}

# rh_children PID: the direct children of PID (pgrep, else /proc).
rh_children() {
  if command -v pgrep >/dev/null 2>&1; then
    pgrep -P "$1" 2>/dev/null || true
    return 0
  fi
  local s pid ppid
  for s in /proc/[0-9]*/stat; do
    read -r pid _ _ ppid _ <"$s" 2>/dev/null || continue
    [ "$ppid" != "$1" ] || printf '%s\n' "$pid"
  done
}

# rh_kill_tree PID: TERM PID and every descendant (deepest first). A background pipeline or a
# function run with & leaves kubectl as a grandchild; killing only $! would leave it hanging.
rh_kill_tree() {
  local c
  [ -n "${1:-}" ] || return 0
  for c in $(rh_children "$1"); do rh_kill_tree "$c"; done
  kill "$1" 2>/dev/null || true
}

# --- detached loops in a runner pod (probe-writer run, stop-probe sql) --------------------------------
# The loop runs in the runner under setsid/nohup with stdin, stdout and stderr detached from the kubectl
# session. It writes only to its log file RLOG in the runner, records its pid in RLOG.pid, stops at its
# deadline or as soon as RLOG.stop exists, and on exit appends "# ended_ms=..." and creates RLOG.done.
# A stalled or broken kubectl stream therefore neither stalls nor ends the measurement, and stopping
# does not depend on the stream: the local side only follows the file (display) and fetches it at the end.
# shellcheck disable=SC2016 # expanded in the pod
RH_DETACH_PRE='RH_RLOG=$1; shift
echo "$$" >"$RH_RLOG.pid"
trap '"'"'printf "# ended_ms=%s\n" "$(now_ms)" >>"$RH_RLOG"; : >"$RH_RLOG.done"'"'"' EXIT
rh_stopped() { [ -e "$RH_RLOG.stop" ]; }
'
# shellcheck disable=SC2016 # expanded in the pod
RH_RUNNER_ALIVE='r=$1
alive() {
  local p
  p=$(cat "$r.pid" 2>/dev/null) || return 1
  [ -n "$p" ] && [ ! -e "$r.done" ] && kill -0 "$p" 2>/dev/null &&
    ! grep -q "^[0-9]* ([^)]*) Z" "/proc/$p/stat" 2>/dev/null
}
'

# rh_runner_start NS POD CONTAINER RLOG LOOP ARGS...: start LOOP detached in the runner. LOOP sees
# RH_REMOTE_PRE's functions, RH_RLOG and rh_stopped, and ARGS as $1...; it must write to "$RH_RLOG" only.
rh_runner_start() {
  local ns="$1" pod="$2" c="$3" rlog="$4" loop="$5" start
  shift 5
  # shellcheck disable=SC2016 # expanded in the pod
  start='r=$1; shift
[ ! -e "$r" ] || { echo "rehearsal: $r exists in the runner; pick a new run id" >&2; exit 96; }
: >"$r" || exit 96
L=
IFS= read -r -d "" L <<'"'"'RH_LOOP_EOF'"'"' || true
'"$RH_REMOTE_PRE$RH_DETACH_PRE$loop"'
RH_LOOP_EOF
if command -v setsid >/dev/null 2>&1; then
  setsid nohup bash -c "$L" rh-loop "$RH_U" "$r" "$@" </dev/null >/dev/null 2>>"$r.err" &
else
  nohup bash -c "$L" rh-loop "$RH_U" "$r" "$@" </dev/null >/dev/null 2>>"$r.err" &
fi
i=0
while [ ! -s "$r.pid" ] && [ "$i" -lt 100 ]; do sleep 0.1; i=$((i + 1)); done
[ -s "$r.pid" ] || { echo "rehearsal: the loop did not start" >&2; cat "$r.err" >&2; exit 95; }
echo "started pid $(cat "$r.pid")"'
  rh_remote_sql "$ns" "$pod" "$c" "$start" "$rlog" "$@"
}

# rh_runner_exec NS POD CONTAINER SCRIPT ARGS...: a short script in the runner (no credentials).
rh_runner_exec() {
  local ns="$1" pod="$2" c="$3" s="$4"
  shift 4
  rh_k -n "$ns" exec "$pod" ${c:+-c "$c"} -- bash -c "$s" rh-runner "$@"
}

# rh_runner_status NS POD CONTAINER RLOG: prints alive, ended, or nothing when the runner is unreachable.
rh_runner_status() {
  # shellcheck disable=SC2016 # expanded in the pod
  rh_runner_exec "$1" "$2" "$3" "$RH_RUNNER_ALIVE"'if alive; then echo alive; else echo ended; fi' "$4" 2>/dev/null |
    grep -E -x 'alive|ended' | tail -1
}

# rh_runner_stop NS POD CONTAINER RLOG WAIT_S: create RLOG.stop and wait until the loop has ended.
rh_runner_stop() {
  local i=0 st
  # shellcheck disable=SC2016 # expanded in the pod
  rh_runner_exec "$1" "$2" "$3" 'touch "$1.stop"' "$4" >/dev/null 2>&1 ||
    rh_log "could not create the stop file in $1/$2 (the loop still ends at its deadline)"
  while [ "$i" -lt "$5" ]; do
    st=$(rh_runner_status "$1" "$2" "$3" "$4")
    [ "$st" != ended ] || return 0
    sleep 1
    i=$((i + 1))
  done
  rh_log "the loop in $1/$2 has not confirmed its end after $5 s"
  return 1
}

# rh_runner_fetch NS POD CONTAINER RLOG OUT: copy the runner's log to OUT (atomically).
rh_runner_fetch() {
  local tmp="$5.fetch.$$"
  if RH_REQUEST_TIMEOUT=120s rh_k -n "$1" exec "$2" ${3:+-c "$3"} -- cat "$4" >"$tmp"; then
    mv -f "$tmp" "$5"
  else
    rm -f "$tmp"
    return 1
  fi
}

# rh_runner_follow NS POD CONTAINER RLOG DEADLINE_MS SINK...: show the runner's log as it grows,
# piped into SINK, until the loop ends (0), DEADLINE_MS passes (1) or RH_INTERRUPTED is set by the
# caller's trap (130). A broken or hung stream is killed and reconnected; it never affects the loop.
RH_INTERRUPTED=0
rh_runner_follow() {
  local ns="$1" pod="$2" c="$3" r="$4" deadline="$5" from=+1 fp st
  shift 5
  # shellcheck disable=SC2016 # expanded in the pod
  local follow='from=$2
tail -n "$from" -f "$r" & t=$!
while alive; do sleep 1; done
sleep 1; kill "$t" 2>/dev/null; wait "$t" 2>/dev/null'
  while :; do
    (rh_k_stream -n "$ns" exec "$pod" ${c:+-c "$c"} -- bash -c "$RH_RUNNER_ALIVE$follow" rh-follow "$r" "$from" | "$@") &
    fp=$!
    while kill -0 "$fp" 2>/dev/null && [ "$RH_INTERRUPTED" = 0 ] && [ "$(rh_now_ms)" -lt "$deadline" ]; do sleep 1; done
    rh_kill_tree "$fp"
    wait "$fp" 2>/dev/null
    [ "$RH_INTERRUPTED" = 0 ] || return 130
    if [ "$(rh_now_ms)" -ge "$deadline" ]; then
      rh_log "the follow deadline passed; the loop in $ns/$pod has a deadline of its own"
      return 1
    fi
    st=$(rh_runner_status "$ns" "$pod" "$c" "$r")
    [ "$st" != ended ] || return 0
    if [ "$st" = alive ]; then rh_log "the stream from $ns/$pod ended while the loop runs on; reconnecting"
    else rh_log "cannot reach $ns/$pod; retrying (the loop keeps running there)"; fi
    from=0
    sleep 2
  done
}

# Durations of the runner loops: default and hard cap (a loop never runs without a deadline).
RH_DEFAULT_DURATION=3600
RH_MAX_DURATION=21600
rh_duration() { # rh_duration VALUE: validated duration in seconds (empty = default)
  local d="${1:-$RH_DEFAULT_DURATION}"
  rh_posint --duration "$d"
  [ "$d" -le "$RH_MAX_DURATION" ] || rh_die "--duration above $RH_MAX_DURATION s (6 h) is not allowed"
  printf '%s' "$d"
}

# rh_sql NS POD CONTAINER HOST DB QUERY [SEPARATOR]: one sqlcmd call in the pod; rows on stdout,
# no headers, columns separated by SEPARATOR (default |). Queries start with SET NOCOUNT ON.
rh_sql() {
  local ns="$1" pod="$2" c="$3" host="$4" db="$5" q="$6" sep="${7:-|}"
  rh_check_host "$host"
  # shellcheck disable=SC2016 # expanded in the pod
  rh_remote_sql "$ns" "$pod" "$c" 'sq "$1" "$2" "$3" "$4" "$5" "$6"' "$host" "$db" \
    "${REHEARSAL_LOGIN_TIMEOUT:-10}" "${REHEARSAL_QUERY_TIMEOUT:-60}" "$sep" "$q"
}

# rh_targets: SQL pods to act on, one "namespace pod container" line each.
#   --tier old|new|all   the old OMS_AG pods (sql-ag, app=oms-ag) and/or the new tier's members
#   --pod ns/pod[:container] (repeatable)
RH_TARGET_ARGS=()
rh_targets() {
  local tier="" spec ns pod c out=""
  local -a pods=()
  set -- "${RH_TARGET_ARGS[@]}"
  while [ $# -gt 0 ]; do
    case "$1" in
      --tier) tier="$2"; shift 2 ;;
      --pod) pods+=("$2"); shift 2 ;;
      *) rh_die "internal: target arg $1" ;;
    esac
  done
  [ -n "$tier" ] || [ "${#pods[@]}" -gt 0 ] || tier=old
  case "$tier" in
    '') ;;
    old | new | all)
      if [ "$tier" = old ] || [ "$tier" = all ]; then
        out+=$(rh_k -n "$RH_OLD_NS" get pods -l "$RH_OLD_SELECTOR" -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' |
          awk -v ns="$RH_OLD_NS" -v c="$RH_SQL_CONTAINER" 'NF {print ns, $1, c}')$'\n'
      fi
      if [ "$tier" = new ] || [ "$tier" = all ]; then
        out+=$(rh_k -n "$RH_NEW_NS" get pods -l "$RH_NEW_SELECTOR" -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null |
          awk -v ns="$RH_NEW_NS" -v c="$RH_SQL_CONTAINER" 'NF {print ns, $1, c}')$'\n'
      fi
      ;;
    *) rh_die "--tier must be old, new or all" ;;
  esac
  for spec in "${pods[@]}"; do
    ns=${spec%%/*}; pod=${spec#*/}; c=$RH_SQL_CONTAINER
    case "$pod" in *:*) c=${pod#*:}; pod=${pod%%:*} ;; esac
    [ -n "$ns" ] && [ -n "$pod" ] && [ "$ns" != "$spec" ] || rh_die "--pod must be namespace/pod[:container]"
    out+="$ns $pod $c"$'\n'
  done
  printf '%s' "$out" | awk 'NF && !seen[$0]++'
}

rh_outdir() { # rh_outdir NAME: create and print the output directory
  local d="${REHEARSAL_OUT:-$RH_DIR/out}/$1"
  mkdir -p "$d" || rh_die "cannot create $d"
  printf '%s' "$d"
}

rh_ts() { date -u +%Y%m%dT%H%M%SZ; }

# rh_pod_spec SPEC: split "namespace/pod[:container]" into RH_P_NS RH_P_POD RH_P_C (globals the
# tools read).
# shellcheck disable=SC2034
rh_pod_spec() {
  local spec="$1"
  RH_P_NS=${spec%%/*}; RH_P_POD=${spec#*/}; RH_P_C=$RH_SQL_CONTAINER
  case "$RH_P_POD" in *:*) RH_P_C=${RH_P_POD#*:}; RH_P_POD=${RH_P_POD%%:*} ;; esac
  [ -n "$RH_P_NS" ] && [ -n "$RH_P_POD" ] && [ "$RH_P_NS" != "$spec" ] || rh_die "'$spec' must be namespace/pod[:container]"
}

# rh_target_list: rh_targets with the errors kept (exits when no pod is found).
rh_target_list() {
  local t
  t=$(rh_targets) || exit $?
  [ -n "$t" ] || rh_die "no SQL pods found for ${RH_TARGET_ARGS[*]:-the old tier}"
  printf '%s\n' "$t"
}

rh_need_val() { [ $# -ge 2 ] && [ -n "$2" ] || rh_die "$1 needs a value"; }
rh_posint() { [[ "$2" =~ ^[1-9][0-9]{0,8}$ ]] || rh_die "$1 must be a positive whole number, got '$2'"; }
