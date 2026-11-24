#!/usr/bin/env bash
# shellcheck shell=bash
# Timed network cuts for the SQLOP-18 rehearsal (netcut-member.sh, netcut-node.sh). Sourced after
# lib/common.sh; every function here needs kit_init (the preflight) to have passed in this process.
#
# How a cut is guaranteed to end. The rules are put in by a privileged helper pod in namespace
# sqlop-dev-chaos and removed by four independent means, so no single failure leaves a cut behind:
#  1. every DROP rule carries "-m time --datestop <end, UTC>": the KERNEL stops matching it at the end
#     time, even if the helper pod, its node agent or this script are killed (the rule stays, inert);
#     a helper that cannot add a rule with the time match removes what it added and exits: no cut;
#  2. the helper sleeps for the cut, then deletes its chains, and also does so on TERM/INT/HUP/exit
#     (deleting the pod sends TERM; terminationGracePeriodSeconds gives it time);
#  3. this script deletes the helper pod when it exits for any reason (trap), which triggers 2;
#  4. activeDeadlineSeconds ends the helper pod shortly after the cut; cleanup.sh deletes any helper
#     pod left over (label sqlop-devkit/component=netcut).
# A helper first removes chains a previous helper may have left, so a new cut never stacks on an old one.
#
# Whether a cut stays effective is measured, not assumed. On a node, the CNI's agent (Calico Felix in
# Canal on oms-dev, refresh every 60 s) puts its own jumps back at the top of INPUT/OUTPUT/FORWARD when it
# finds them displaced, and its chains ACCEPT allowed traffic: the cut's jumps would then no longer be
# first. So during the cut the helper checks every 5 s that each jump is still rule 1 of its hook and
# puts it back when it is not (REPINNED in the log; between a displacement and the re-pin, at most about
# 5 s, traffic may pass), prints the hooks and the chains' packet counters at the start, the middle and
# the end, and, when given PROBES (ip:port, e.g. a peer node's kubelet 10250), probes each one before the
# cut (baseline: a target already unreachable proves nothing and is dropped) and on every check during
# it. A probe that connects during the cut makes the helper report CUT NOT EFFECTIVE and netcut_run fail.

# Pinned by digest and NOT taken from the environment: it runs privileged. Same image as lib/test.sh (v0.13).
NETCUT_IMAGE=docker.io/nicolaka/netshoot@sha256:a20c2531bf35436ed3766cd6cfe89d352b050ccc4d7005ce6400adf97503da1b
NETCUT_MAX_SECONDS=600
# Namespaces whose pods a member cut may target: the kit's SQL tier, the SQLOP-18 new tier, and the
# old tier (sql-ag, only on a dev cluster listed in dev-clusters.sha256).
NETCUT_POD_NAMESPACES="$NS_SQL sqlop sql-ag"

# The helper's program (POSIX sh, runs in the netshoot image). Inputs from the pod's environment:
#   MODE=netns (TARGET_UID, TARGET_PATTERN: enter that pod's network namespace) | host (hostNetwork pod)
#   CUT_SECONDS, RULES (lines "IN|OUT|FWD <iptables match and target>"), PROBES (optional "ip:port ...")
# shellcheck disable=SC2016 # expanded by the helper's shell, not here
NETCUT_HELPER='set -u
CH_IN=SQLOPCUT_IN CH_OUT=SQLOPCUT_OUT CH_FWD=SQLOPCUT_FWD
PID=""
if [ "$MODE" = netns ]; then
  u2=$(echo "$TARGET_UID" | tr - _)
  for p in $(pgrep -f "$TARGET_PATTERN"); do
    if grep -qE "$TARGET_UID|$u2" "/proc/$p/cgroup" 2>/dev/null; then PID=$p; break; fi
  done
  [ -n "$PID" ] || { echo "NO CUT: no process matching $TARGET_PATTERN in pod $TARGET_UID"; exit 3; }
fi
ipt() { if [ -n "$PID" ]; then nsenter -t "$PID" -n iptables "$@"; else iptables "$@"; fi; }
probe() { w=${2:-2}; if [ -n "$PID" ]; then nsenter -t "$PID" -n nc -z -w "$w" "${1%:*}" "${1##*:}"; else nc -z -w "$w" "${1%:*}" "${1##*:}"; fi >/dev/null 2>&1; }
pinned() { ipt -S "$1" 1 2>/dev/null | grep -q -- "-j $2\$"; }
repin() {
  for pair in INPUT:$CH_IN OUTPUT:$CH_OUT FORWARD:$CH_FWD; do
    hook=${pair%%:*} ch=${pair#*:}
    pinned "$hook" "$ch" && continue
    while ipt -D "$hook" -j "$ch" 2>/dev/null; do :; done
    ipt -I "$hook" 1 -j "$ch" && echo "REPINNED $ch to rule 1 of $hook at $(date -u +%H:%M:%SZ) (something was put above it)"
  done
}
counters() {
  echo "COUNTERS $1 $(date -u +%H:%M:%SZ)"
  for hook in INPUT OUTPUT FORWARD; do ipt -S "$hook" 1 2>/dev/null | sed "s/^/  rule 1: /"; done
  for ch in $CH_IN $CH_OUT $CH_FWD; do ipt -L "$ch" -v -n -x 2>/dev/null | sed "s/^/  /"; done
}
restore() {
  for pair in INPUT:$CH_IN OUTPUT:$CH_OUT FORWARD:$CH_FWD; do
    hook=${pair%%:*} ch=${pair#*:}
    while ipt -D "$hook" -j "$ch" 2>/dev/null; do :; done
    ipt -F "$ch" 2>/dev/null; ipt -X "$ch" 2>/dev/null
  done
  echo "RESTORED $(date -u +%Y-%m-%dT%H:%M:%SZ)"
}
restore >/dev/null
live=""
for t in ${PROBES:-}; do
  if probe "$t"; then live="$live $t"; else echo "PROBE BASELINE $t unreachable before the cut: not used"; fi
done
now=$(date +%s); end=$((now + CUT_SECONDS))
stop=$(date -u -d "@$end" +%Y-%m-%dT%H:%M:%S 2>/dev/null)
[ -n "$stop" ] || { echo "NO CUT: cannot compute the end time"; exit 3; }
trap "restore; exit 0" TERM INT HUP
trap restore EXIT
for pair in INPUT:$CH_IN OUTPUT:$CH_OUT FORWARD:$CH_FWD; do
  ch=${pair#*:}
  ipt -N "$ch" || { echo "NO CUT: cannot create chain $ch"; exit 3; }
done
echo "$RULES" | while read -r dir args; do
  [ -n "$dir" ] || continue
  case "$dir" in IN) ch=$CH_IN ;; OUT) ch=$CH_OUT ;; FWD) ch=$CH_FWD ;; *) echo "NO CUT: bad rule $dir"; exit 3 ;; esac
  # shellcheck disable=SC2086
  ipt -A "$ch" -m time --datestop "$stop" $args || { echo "NO CUT: rule refused (is xt_time available?): $dir $args"; exit 3; }
done || exit 3
if ! { ipt -I INPUT 1 -j "$CH_IN" && ipt -I OUTPUT 1 -j "$CH_OUT" && ipt -I FORWARD 1 -j "$CH_FWD"; }; then
  echo "NO CUT: cannot hook the chains"; exit 3
fi
echo "CUT ACTIVE $(date -u +%Y-%m-%dT%H:%M:%SZ) until $stop UTC (kernel expiry)"
ipt -S "$CH_IN"; ipt -S "$CH_OUT"; ipt -S "$CH_FWD"
counters start
half=$((now + CUT_SECONDS / 2)) mid=0 reached=0 probes=0
# One probe round as soon as the cut is hooked, then a check (re-pin, probes) at most every 5 s and at
# least 1 s before the end: a short cut, or a slow start that ate into the cut, still gets measured
# (the earlier loop slept up to 5 s first and skipped every check when the end came within that sleep).
# probe_round: each target once, only while the cut lasts: the clock is checked before each probe, nc waits
# at most the time left, and a connection counts only when it completed before the end (a short cut must
# not report a connection made after the rules expired as "CUT NOT EFFECTIVE").
probe_round() {
  for t in $live; do
    tl=$((end - $(date +%s)))
    [ "$tl" -gt 0 ] || return 0
    [ "$tl" -le 2 ] || tl=2
    probes=$((probes + 1))
    if probe "$t" "$tl" && [ "$(date +%s)" -lt "$end" ]; then
      reached=$((reached + 1)); echo "PROBE $t CONNECTED during the cut at $(date -u +%H:%M:%SZ)"
    fi
  done
}
probe_round
while :; do
  left=$((end - $(date +%s)))
  [ "$left" -gt 1 ] || break
  left=$((left - 1))
  [ "$left" -le 5 ] || left=5
  sleep "$left" &
  wait $!
  [ "$(date +%s)" -lt "$end" ] || break
  repin
  if [ "$mid" = 0 ] && [ "$(date +%s)" -ge "$half" ]; then mid=1; counters middle; fi
  probe_round
done
counters end
if [ -z "$live" ]; then echo "CUT EFFECT NOT MEASURED (no probe target)"
elif [ "$reached" = 0 ]; then echo "CUT EFFECTIVE: $probes probes of$live during the cut, none connected"
else echo "CUT NOT EFFECTIVE: $reached of $probes probes connected during the cut"; fi
restore
trap - EXIT
exit 0'

netcut_require() { # netcut_require SECONDS: the opt-ins every cut needs
  [ "$ALLOW_PRIVILEGED" = 1 ] || die "a network cut needs a privileged helper pod: re-run with --allow-privileged (owner decision, docs/dev-cluster-testing.md)"
  [[ "$1" =~ ^[0-9]+$ ]] && [ "$1" -ge 1 ] && [ "$1" -le "$NETCUT_MAX_SECONDS" ] || die "--seconds must be 1..$NETCUT_MAX_SECONDS (got '$1')"
}

# netcut_chaos_ns: the privileged namespace of the helper pods (install.sh creates it; created here the
# same way when the kit is not installed, e.g. for a cut on the old tier).
netcut_chaos_ns() {
  k get ns "$NS_CHAOS" >/dev/null 2>&1 && return 0
  k create namespace "$NS_CHAOS" --dry-run=client -o yaml |
    k label --local -f - "$KIT_SELECTOR" pod-security.kubernetes.io/enforce=privileged -o yaml |
    k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
}

# netcut_run NAME NODE MODE SECONDS RULES [TARGET_UID TARGET_PATTERN TARGET PROBES]: start the helper pod,
# wait for it to report, and return 0 only when it reported CUT ACTIVE and RESTORED and no probe connected
# during the cut (5 when one did).
netcut_run() {
  local name="$1" node="$2" mode="$3" secs="$4" rules="$5" tuid="${6:-}" tpat="${7:-}" target="${8:-}" probes="${9:-}"
  [[ "$probes" =~ ^([0-9a-f:.]+:[0-9]+( |$))*$ ]] || die "bad probe list: $probes"
  local hostnet=false hostpid=false
  if [ "$mode" = host ]; then hostnet=true; else hostpid=true; fi
  netcut_chaos_ns
  jq -n --arg name "$name" --arg ns "$NS_CHAOS" --arg node "$node" --arg img "$NETCUT_IMAGE" \
    --arg kl "$KIT_LABEL_KEY" --arg kv "$KIT_LABEL_VAL" --arg mode "$mode" --arg secs "$secs" \
    --arg rules "$rules" --arg probes "$probes" --arg tuid "$tuid" --arg tpat "$tpat" --arg target "$target" --arg prog "$NETCUT_HELPER" \
    --argjson hostnet "$hostnet" --argjson hostpid "$hostpid" --argjson deadline "$((secs + 120))" '
    {apiVersion: "v1", kind: "Pod",
     metadata: {name: $name, namespace: $ns,
       labels: {($kl): $kv, "sqlop-devkit/component": "netcut"},
       annotations: {"sqlop-devkit/cut-target": $target, "sqlop-devkit/cut-seconds": $secs, "sqlop-devkit/cut-rules": $rules}},
     spec: {nodeName: $node, hostNetwork: $hostnet, hostPID: $hostpid, restartPolicy: "Never",
       activeDeadlineSeconds: $deadline, terminationGracePeriodSeconds: 15,
       tolerations: [{operator: "Exists"}],
       containers: [{name: "netcut", image: $img, command: ["sh", "-c", $prog],
         env: [{name: "MODE", value: $mode}, {name: "CUT_SECONDS", value: $secs}, {name: "RULES", value: $rules}, {name: "PROBES", value: $probes},
               {name: "TARGET_UID", value: $tuid}, {name: "TARGET_PATTERN", value: $tpat}],
         securityContext: {privileged: true},
         resources: {requests: {cpu: "10m", memory: "16Mi"}, limits: {memory: "64Mi"}}}]}}' |
    k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
  # From here the pod exists: whatever happens to this script, the pod is deleted (TERM -> restore).
  trap 'k -n "$NS_CHAOS" delete pod "'"$name"'" --wait=false --ignore-not-found >/dev/null 2>&1 || true' EXIT
  log "helper $NS_CHAOS/$name started on $node; cut of ${secs}s"
  local start phase logs="" limit=$((secs + 150))
  start=$(epoch)
  while :; do
    phase=$(k -n "$NS_CHAOS" get pod "$name" -o jsonpath='{.status.phase}' 2>/dev/null || true)
    case "$phase" in Succeeded|Failed) break ;; esac
    # A node-wide cut can stop the API from reaching the node: reads may fail during the cut.
    [ $(( $(epoch) - start )) -lt "$limit" ] || { log "helper not finished after ${limit}s (phase '$phase')"; break; }
    sleep 3
  done
  logs=$(k -n "$NS_CHAOS" logs "$name" 2>/dev/null || true)
  printf '%s\n' "$logs" | sed 's/^/  helper: /' >&2
  if [[ "$logs" == *"NO CUT"* ]] || [[ "$logs" != *"CUT ACTIVE"* ]]; then
    log "NO CUT was made (see the helper output above)"; return 3
  fi
  if [[ "$logs" != *RESTORED* ]]; then
    log "the helper did not report RESTORED: the kernel time match still ends the cut at its end time; check with cleanup.sh"
    return 4
  fi
  if [[ "$logs" == *"CUT NOT EFFECTIVE"* ]]; then
    log "the cut was made and restored but was NOT effective: a probe connected during it (see PROBE/REPINNED above)"
    return 5
  fi
  [[ "$logs" != *REPINNED* ]] || log "NOTE: the cut's jumps were displaced and re-pinned during the cut (see REPINNED above)"
  if [[ "$logs" == *"CUT EFFECTIVE"* ]]; then log "cut made, effective (probes), and restored"; else log "cut made and restored (effect not measured)"; fi
}
