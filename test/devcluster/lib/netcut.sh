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

# Pinned by digest and NOT taken from the environment: it runs privileged. Same image as lib/test.sh (v0.13).
NETCUT_IMAGE=docker.io/nicolaka/netshoot@sha256:a20c2531bf35436ed3766cd6cfe89d352b050ccc4d7005ce6400adf97503da1b
NETCUT_MAX_SECONDS=600
# Namespaces whose pods a member cut may target: the kit's SQL tier, the SQLOP-18 new tier, and the
# old tier (sql-ag, only on a dev cluster listed in dev-clusters.sha256).
NETCUT_POD_NAMESPACES="$NS_SQL sqlop sql-ag"

# The helper's program (POSIX sh, runs in the netshoot image). Inputs from the pod's environment:
#   MODE=netns (TARGET_UID, TARGET_PATTERN: enter that pod's network namespace) | host (hostNetwork pod)
#   CUT_SECONDS, RULES (lines "IN|OUT|FWD <iptables match and target>")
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
restore() {
  for pair in INPUT:$CH_IN OUTPUT:$CH_OUT FORWARD:$CH_FWD; do
    hook=${pair%%:*} ch=${pair#*:}
    while ipt -D "$hook" -j "$ch" 2>/dev/null; do :; done
    ipt -F "$ch" 2>/dev/null; ipt -X "$ch" 2>/dev/null
  done
  echo "RESTORED $(date -u +%Y-%m-%dT%H:%M:%SZ)"
}
restore >/dev/null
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
sleep "$CUT_SECONDS" &
wait $!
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

# netcut_run NAME NODE MODE SECONDS RULES [TARGET_UID TARGET_PATTERN TARGET]: start the helper pod, wait
# for it to report, and return 0 only when it reported both CUT ACTIVE and RESTORED.
netcut_run() {
  local name="$1" node="$2" mode="$3" secs="$4" rules="$5" tuid="${6:-}" tpat="${7:-}" target="${8:-}"
  local hostnet=false hostpid=false
  if [ "$mode" = host ]; then hostnet=true; else hostpid=true; fi
  netcut_chaos_ns
  jq -n --arg name "$name" --arg ns "$NS_CHAOS" --arg node "$node" --arg img "$NETCUT_IMAGE" \
    --arg kl "$KIT_LABEL_KEY" --arg kv "$KIT_LABEL_VAL" --arg mode "$mode" --arg secs "$secs" \
    --arg rules "$rules" --arg tuid "$tuid" --arg tpat "$tpat" --arg target "$target" --arg prog "$NETCUT_HELPER" \
    --argjson hostnet "$hostnet" --argjson hostpid "$hostpid" --argjson deadline "$((secs + 120))" '
    {apiVersion: "v1", kind: "Pod",
     metadata: {name: $name, namespace: $ns,
       labels: {($kl): $kv, "sqlop-devkit/component": "netcut"},
       annotations: {"sqlop-devkit/cut-target": $target, "sqlop-devkit/cut-seconds": $secs, "sqlop-devkit/cut-rules": $rules}},
     spec: {nodeName: $node, hostNetwork: $hostnet, hostPID: $hostpid, restartPolicy: "Never",
       activeDeadlineSeconds: $deadline, terminationGracePeriodSeconds: 15,
       tolerations: [{operator: "Exists"}],
       containers: [{name: "netcut", image: $img, command: ["sh", "-c", $prog],
         env: [{name: "MODE", value: $mode}, {name: "CUT_SECONDS", value: $secs}, {name: "RULES", value: $rules},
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
  log "cut made and restored"
}
