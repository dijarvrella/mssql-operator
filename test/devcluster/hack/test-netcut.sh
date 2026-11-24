#!/usr/bin/env bash
# Offline test of the network-cut tools (netcut-member.sh, netcut-node.sh, lib/netcut.sh) with a stubbed
# kubectl and a stubbed iptables: no cluster, no privileges. Run by make dev-kit-test.
#  - the helper program: a cut adds every rule with the kernel time match and restores at the end; a
#    refused time match makes NO cut; TERM restores at once;
#  - both scripts refuse when the preflight refuses (exit 90) and without --allow-privileged;
#  - dry runs: the rules each script would put in, and the refusals of non-SQL targets.
set -euo pipefail
kit="$(cd "$(dirname "$0")/.." && pwd)"
work=$(mktemp -d "${TMPDIR:-/tmp}/netcut-test.XXXXXX")
trap 'rm -rf "$work"' EXIT
failed=0
ok() { echo "ok   $*"; }
bad() { echo "FAIL $*"; failed=1; }

# ---- 1. the helper program ------------------------------------------------------------------------
mkdir -p "$work/bin"
cat > "$work/bin/iptables" <<'STUB'
#!/bin/sh
echo "iptables $*" >> "$IPT_LOG"
case "$*" in
  "-D "*) exit 1 ;;
  *"--datestop"*) [ -n "${FAIL_TIME:-}" ] && exit 1 ;;
  "-I INPUT 1 -j SQLOPCUT_IN") : > "$IPT_LOG.cut" ;;
  "-X SQLOPCUT_IN") rm -f "$IPT_LOG.cut" ;;
  # rule 1 of a hook: the cut's jump, unless DISPLACE says another agent's jump was put above it
  "-S INPUT 1") [ -z "${DISPLACE:-}" ] && echo "-A INPUT -j SQLOPCUT_IN" ;;
  "-S OUTPUT 1") [ -z "${DISPLACE:-}" ] && echo "-A OUTPUT -j SQLOPCUT_OUT" ;;
  "-S FORWARD 1") [ -z "${DISPLACE:-}" ] && echo "-A FORWARD -j SQLOPCUT_FWD" ;;
esac
exit 0
STUB
chmod +x "$work/bin/iptables"
# nc: connects unless the cut is hooked (NC_LEAK: always connects; NC_DOWN: never connects; NC_EXPIRY: during
# the cut a probe waits up to its -w and connects only once the rules' --datestop (the kernel expiry) has
# passed, as the real kernel would let it through)
cat > "$work/bin/nc" <<'STUB'
#!/bin/sh
[ -n "${NC_DOWN:-}" ] && exit 1
[ -n "${NC_LEAK:-}" ] && exit 0
if [ -n "${NC_EXPIRY:-}" ] && [ -f "$IPT_LOG.cut" ]; then
  w=2; while [ $# -gt 0 ]; do [ "$1" = -w ] && w=$2; shift; done
  stop=$(sed -n 's/.*--datestop \([^ ]*\).*/\1/p' "$IPT_LOG" | head -1)
  end=$(python3 -c 'import sys,calendar,time; print(calendar.timegm(time.strptime(sys.argv[1], "%Y-%m-%dT%H:%M:%S")))' "$stop")
  give=$(( $(date +%s) + w ))
  while [ "$(date +%s)" -lt "$give" ]; do [ "$(date +%s)" -ge "$end" ] && exit 0; sleep 0.2; done
  exit 1
fi
[ -f "$IPT_LOG.cut" ] && exit 1
exit 0
STUB
chmod +x "$work/bin/nc"
if ! date -u -d @0 +%Y >/dev/null 2>&1; then # BSD date (macOS): emulate "date -u -d @N +FMT"
  cat > "$work/bin/date" <<'STUB'
#!/bin/sh
case "$*" in *"-d @"*) n=$(echo "$*" | sed -E 's/.*-d @([0-9]+).*/\1/'); exec /bin/date -u -r "$n" +%Y-%m-%dT%H:%M:%S ;; *) exec /bin/date "$@" ;; esac
STUB
  chmod +x "$work/bin/date"
fi
prog=$(bash -c 'NS_SQL=x; source "$1/lib/netcut.sh"; printf "%s\n" "$NETCUT_HELPER"' _ "$kit")
helper() { IPT_LOG="$work/ipt.log" PATH="$work/bin:$PATH" MODE=host sh -c "$prog"; }
: > "$work/ipt.log"
out=$(CUT_SECONDS=1 RULES=$'IN -s 10.0.0.1 -j DROP\nOUT -d 10.0.0.1 -j DROP\nFWD -d 10.2.0.0/24 -j DROP' helper 2>&1) && rc=0 || rc=$?
adds=$(grep -c ' -A ' "$work/ipt.log" || true); timed=$(grep -c ' -A .*-m time --datestop ' "$work/ipt.log" || true)
if [ "$rc" = 0 ] && [[ "$out" == *"CUT ACTIVE"*RESTORED* ]] && [ "$adds" = 3 ] && [ "$timed" = 3 ] &&
   [ "$(grep -c ' -I \(INPUT\|OUTPUT\|FORWARD\) 1 -j SQLOPCUT_' "$work/ipt.log")" = 3 ] &&
   [ "$(sed -n '$p' "$work/ipt.log")" = "iptables -X SQLOPCUT_FWD" ]; then
  ok "helper: 3 rules, each with the kernel time match, hooked, then restored"
else bad "helper normal run (rc $rc, adds $adds, timed $timed): $out"; fi
: > "$work/ipt.log"
out=$(FAIL_TIME=1 CUT_SECONDS=1 RULES='IN -s 10.0.0.1 -j DROP' helper 2>&1) && rc=0 || rc=$?
if [ "$rc" = 3 ] && [[ "$out" == *"NO CUT"* ]] && ! grep -q ' -I ' "$work/ipt.log"; then
  ok "helper: no time match, no cut (rc 3, nothing hooked)"
else bad "helper without time match (rc $rc): $out"; fi
: > "$work/ipt.log"
IPT_LOG="$work/ipt.log" PATH="$work/bin:$PATH" MODE=host CUT_SECONDS=60 RULES='IN -s 10.0.0.1 -j DROP' sh -c "$prog" > "$work/term.out" 2>&1 &
# Wait (bounded, 30 s) until the cut is really active before TERM, then the restore must come long
# before the 60 s cut would end by itself (10 s: generous for a slow runner, still a clear "at once").
hp=$!; for _ in $(seq 1 300); do grep -q 'CUT ACTIVE' "$work/term.out" 2>/dev/null && break; sleep 0.1; done
t0=$(date +%s); kill -TERM "$hp"; wait "$hp" && rc=0 || rc=$?; t1=$(date +%s)
if grep -q 'CUT ACTIVE' "$work/term.out" && grep -q RESTORED "$work/term.out" && [ $((t1 - t0)) -le 10 ] && [ "$(sed -n '$p' "$work/ipt.log")" = "iptables -X SQLOPCUT_FWD" ]; then
  ok "helper: TERM restores at once (rc $rc)"
else bad "helper TERM: $(cat "$work/term.out")"; fi

# effectiveness: re-pin when displaced, probes during the cut, counters at start/middle/end
: > "$work/ipt.log"
# 12 s: the cut length is wall-clock time and the set-up eats into it; 12 s leaves room for a check on a slow runner
out=$(DISPLACE=1 PROBES="10.0.0.1:10250" CUT_SECONDS=12 RULES='IN -s 10.0.0.1 -j DROP' helper 2>&1) && rc=0 || rc=$?
if [ "$rc" = 0 ] && [[ "$out" == *"REPINNED SQLOPCUT_IN to rule 1 of INPUT"* ]] && [[ "$out" == *"CUT EFFECTIVE: "* ]] &&
   [[ "$out" == *"COUNTERS start"*"COUNTERS middle"*"COUNTERS end"*RESTORED* ]] && [ "$(grep -c ' -I INPUT 1 -j SQLOPCUT_IN' "$work/ipt.log")" -ge 2 ]; then
  ok "helper: displaced jumps re-pinned, probes did not connect: CUT EFFECTIVE, counters start/middle/end"
else bad "helper re-pin/probe (rc $rc): $out"; fi
: > "$work/ipt.log"
out=$(NC_LEAK=1 PROBES="10.0.0.1:10250" CUT_SECONDS=6 RULES='IN -s 10.0.0.1 -j DROP' helper 2>&1) && rc=0 || rc=$?
if [[ "$out" == *"PROBE 10.0.0.1:10250 CONNECTED"* ]] && [[ "$out" == *"CUT NOT EFFECTIVE"* ]] && [[ "$out" == *RESTORED* ]]; then
  ok "helper: a probe that connects during the cut reports CUT NOT EFFECTIVE (and still restores)"
else bad "helper leak (rc $rc): $out"; fi
: > "$work/ipt.log"
out=$(NC_DOWN=1 PROBES="10.0.0.1:10250" CUT_SECONDS=1 RULES='IN -s 10.0.0.1 -j DROP' helper 2>&1) && rc=0 || rc=$?
if [[ "$out" == *"PROBE BASELINE 10.0.0.1:10250 unreachable before the cut"* ]] && [[ "$out" == *"CUT EFFECT NOT MEASURED"* ]]; then
  ok "helper: a probe target unreachable before the cut is not used"
else bad "helper baseline (rc $rc): $out"; fi
# a probe whose wait would run past the cut's end (the rules expire and it connects) is not a leak:
# the helper caps nc -w at the time left and counts only connections completed before the end
: > "$work/ipt.log"
out=$(NC_EXPIRY=1 PROBES="10.0.0.1:10250 10.0.0.2:10250 10.0.0.3:10250" CUT_SECONDS=3 RULES='IN -s 10.0.0.1 -j DROP' helper 2>&1) && rc=0 || rc=$?
if [ "$rc" = 0 ] && [[ "$out" != *"CUT NOT EFFECTIVE"* ]] && [[ "$out" != *"CONNECTED during the cut"* ]] && [[ "$out" == *RESTORED* ]]; then
  ok "helper: probes are bounded by the time left; a connection after the end is not a leak"
else bad "helper probe clock (rc $rc): $out"; fi

# ---- 2./3. the scripts against a stubbed kubectl ------------------------------------------------
cat > "$work/bin/kubectl" <<'STUB'
#!/usr/bin/env bash
kc=""; args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do [ "${args[$i]}" = --kubeconfig ] && kc=${args[$((i + 1))]}; done
all=" $* "
case "$all" in
  *" config view "*)
    case "$all" in
      *'.clusters[*]'*) yq '.clusters[] | .name + " " + .cluster.server' "$kc" | tr ' ' '\t' ;;
      *'.contexts[*]'*) yq '.contexts[] | .name + " " + .context.cluster' "$kc" | tr ' ' '\t' ;;
    esac ;;
  *" get namespace kube-system "*) printf 'dev-uid-netcut' ;;
  *" get namespaces "*) printf 'default\nkube-system\nsqlop-dev\n' ;;
  *" get crd "*) ;;
  *" get configmap sqlop-devkit-allowed "*) [ -f "$STUB_DIR/marker" ] && printf true || exit 1 ;;
  *" get configmap sqlop-devkit-install "*) exit 1 ;;
  *" get nodes "*) cat "$STUB_DIR/nodes.json" ;;
  *" get pod sqlop-dev-a-0 "*)
    case "$all" in
      *'{.status.phase}'*) printf Running ;;
      *'{.spec.nodeName}'*) printf n1 ;;
      *'{.metadata.uid}'*) printf 1111-2222 ;;
      *'{.spec.hostNetwork}'*) ;;
      *' -o json '*) printf '{"spec":{"containers":[{"image":"mcr.microsoft.com/mssql/server@sha256:00"}]}}' ;;
    esac ;;
  *" get pod "*) exit 1 ;;
  *) echo "stub: unexpected call: $*" >&2; exit 2 ;;
esac
STUB
chmod +x "$work/bin/kubectl"
cat > "$work/nodes.json" <<'JSON'
{"items": [
 {"metadata": {"name": "n1", "labels": {"workload": "sql-ag"}}, "spec": {"podCIDR": "10.2.1.0/24"}, "status": {"addresses": [{"type": "InternalIP", "address": "10.81.0.1"}]}},
 {"metadata": {"name": "n2", "labels": {"workload": "sql-ag"}}, "spec": {"podCIDR": "10.2.2.0/24"}, "status": {"addresses": [{"type": "InternalIP", "address": "10.81.0.2"}]}},
 {"metadata": {"name": "n3", "labels": {"workload": "sql-ag"}}, "spec": {"podCIDR": "10.2.3.0/24"}, "status": {"addresses": [{"type": "InternalIP", "address": "10.81.0.3"}]}},
 {"metadata": {"name": "app1", "labels": {"workload": "app"}}, "spec": {"podCIDR": "10.2.9.0/24"}, "status": {"addresses": [{"type": "InternalIP", "address": "10.81.0.9"}]}}
]}
JSON
printf 'apiVersion: v1\nkind: Config\nclusters:\n- {name: c1, cluster: {server: "https://127.0.0.1:6443"}}\ncontexts:\n- {name: dev, context: {cluster: c1, user: u}}\nusers:\n- {name: u, user: {}}\n' > "$work/kc"
export STUB_DIR="$work"
run() { # run SCRIPT ARGS...: prints output, returns the exit code
  PATH="$work/bin:$PATH" bash "$kit/$1" --kubeconfig "$work/kc" --context dev "${@:2}" 2>&1
}
expect() { # expect NAME RC PART SCRIPT ARGS...
  local name="$1" want="$2" part="$3" out rc=0; shift 3
  out=$(run "$@") || rc=$?
  if [ "$rc" = "$want" ] && [[ "$out" == *"$part"* ]]; then ok "$name"; else bad "$name (rc $rc, want $want, '$part'): $out"; fi
}
rm -f "$work/marker"
expect "member cut refused by the preflight (no marker)" 90 "PREFLIGHT REFUSED" netcut-member.sh --allow-privileged --target sqlop-dev/sqlop-dev-a-0 --yes
expect "node cut refused by the preflight (no marker)" 90 "PREFLIGHT REFUSED" netcut-node.sh --allow-privileged --node n1 --yes
touch "$work/marker"
expect "member cut needs --allow-privileged" 1 "--allow-privileged" netcut-member.sh --target sqlop-dev/sqlop-dev-a-0 --yes
expect "node cut needs --allow-privileged" 1 "--allow-privileged" netcut-node.sh --node n1 --yes
expect "seconds bounded" 1 "--seconds must be" netcut-node.sh --allow-privileged --node n1 --seconds 9999
expect "member cut: sql-ag needs a listed dev cluster" 1 "needs a dev cluster listed" netcut-member.sh --allow-privileged --target sql-ag/oms-ag-0
expect "member cut: other namespaces refused" 1 "is not one of" netcut-member.sh --allow-privileged --target kube-system/coredns-1
expect "member cut dry run (5022)" 0 "OUT -p tcp --sport 5022 -j DROP" netcut-member.sh --allow-privileged --target sqlop-dev/sqlop-dev-a-0 --seconds 40
expect "member cut dry run (all ports)" 0 "OUT ! -o lo -j DROP" netcut-member.sh --allow-privileged --target sqlop-dev/sqlop-dev-a-0 --ports all
expect "member cut dry run changes nothing" 0 "DRY RUN" netcut-member.sh --allow-privileged --target sqlop-dev/sqlop-dev-a-0
expect "node cut refuses a non-SQL node" 1 "is not a SQL node" netcut-node.sh --allow-privileged --node app1
expect "node cut refuses a non-SQL peer" 1 "peer app1 is not a SQL node" netcut-node.sh --allow-privileged --node n1 --peers n2,app1
out=$(run netcut-node.sh --allow-privileged --node n1 --seconds 30) || true
if [[ "$out" == *"IN -s 10.81.0.2 -j DROP"* && "$out" == *"OUT -d 10.81.0.3 -j DROP"* && "$out" == *"FWD -d 10.2.3.0/24 -j DROP"* &&
      "$out" != *"10.81.0.9"* && "$out" != *"10.81.0.1 "* && "$out" == *"DRY RUN"* &&
      "$out" == *"must NOT connect): 10.81.0.2:10250 10.81.0.3:10250"* ]]; then
  ok "node cut dry run: both peers' addresses and pod CIDRs, not itself, not the app node; peers' kubelets probed"
else bad "node cut dry run: $out"; fi
expect "node cut scope all is capped" 1 "capped at 120" netcut-node.sh --allow-privileged --node n1 --scope all --seconds 300
exit "$failed"
