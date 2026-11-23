#!/usr/bin/env bash
# Node-level network cut for N seconds (SQLOP-18 rehearsal of the 2026-11-18 incident, where a standby
# node lost its network 17 times for 18-50 s; privileged hostNetwork cut pods on the dev cluster were
# approved by the owner in OQ-07, and the first run on oms-dev is a later, separate step). A privileged hostNetwork helper pod on the node drops, in the NODE's network
# namespace, the node's traffic to and from the other SQL nodes: their node addresses (which also carries
# the overlay's encapsulated pod traffic) and their pod CIDRs (routed pod traffic), both directions.
#
#   test/devcluster/netcut-node.sh --kubeconfig <dev-only file> --context <ctx> --allow-privileged \
#       --node <node> [--peers <node>[,<node>...]] [--scope sql-peers|all] [--seconds 30] [--yes]
#
#   --node        a SQL node: label workload=sql-ag or workload=sqlop, or a member label
#                 (sqlop.digitaldisruptors.tech/member). Any other node is refused. On oms-dev the old pair
#                 AND the new tier share the three workload=sql-ag nodes: a node cut hits both tiers at
#                 once (docs/design/17-dev-rehearsal.md).
#   --peers       the nodes to cut it from (default: every other node with the same workload label or a
#                 member label). Each must be a SQL node too.
#   --scope all   instead of the peers: everything except loopback, including the kubelet's and the API
#                 server's traffic (the node goes dark; capped at 120 s so the node is not marked lost
#                 for long). Every pod on the node is cut, not only SQL Server.
#
# Without --yes it prints what it would do and changes nothing. Refuses unless the preflight passes
# (kit_init) and --allow-privileged is given. How the cut is guaranteed to end, also when the helper
# pod is killed: lib/netcut.sh (kernel time match on every rule, plus restore on exit and on a timer).
set -euo pipefail
# shellcheck source=lib/common.sh
source "$(dirname "$0")/lib/common.sh"
# shellcheck source=lib/netcut.sh
source "$KIT_DIR/lib/netcut.sh"

NODE="" PEERS="" SCOPE=sql-peers SECONDS_CUT=30
kit_init "$@"
set -- "${KIT_ARGS[@]+"${KIT_ARGS[@]}"}"
while [ $# -gt 0 ]; do
  case "$1" in
    --node) NODE="${2:-}"; shift 2 ;;
    --peers) PEERS="${2:-}"; shift 2 ;;
    --scope) SCOPE="${2:-}"; shift 2 ;;
    --seconds) SECONDS_CUT="${2:-}"; shift 2 ;;
    *) die "unknown option $1" ;;
  esac
done
netcut_require "$SECONDS_CUT"
[[ "$NODE" =~ ^[a-z0-9.-]+$ ]] || die "--node is required"
case "$SCOPE" in
  sql-peers) ;;
  all) [ "$SECONDS_CUT" -le 120 ] || die "--scope all is capped at 120 s" ;;
  *) die "--scope must be sql-peers or all" ;;
esac

nodes=$(k get nodes -o json)
# sql_node NAME: prints the node's workload label (or "member") when it is a SQL node, nothing otherwise
sql_node() {
  jq -r --arg n "$1" --arg ml "$L_MEMBER" '.items[] | select(.metadata.name == $n) | .metadata.labels as $l
    | if ($l.workload == "sql-ag" or $l.workload == "sqlop") then $l.workload elif ($l | has($ml)) then "member" else empty end' <<<"$nodes"
}
wl=$(sql_node "$NODE")
[ -n "$wl" ] || die "node $NODE is not a SQL node (workload=sql-ag|sqlop or $L_MEMBER): refused"

rules="" probes=""
if [ "$SCOPE" = all ]; then
  rules=$'IN ! -i lo -j DROP\nOUT ! -o lo -j DROP\nFWD -j DROP'
else
  if [ -z "$PEERS" ]; then
    PEERS=$(jq -r --arg n "$NODE" --arg w "$wl" --arg ml "$L_MEMBER" '[.items[] | select(.metadata.name != $n)
      | select(.metadata.labels.workload == $w or (.metadata.labels | has($ml))) | .metadata.name] | join(",")' <<<"$nodes")
  fi
  [ -n "$PEERS" ] || die "no peer SQL nodes found for $NODE; give --peers"
  for p in ${PEERS//,/ }; do
    [ "$p" != "$NODE" ] || die "--peers lists the node itself"
    [ -n "$(sql_node "$p")" ] || die "peer $p is not a SQL node: refused"
    ips=$(jq -r --arg n "$p" '.items[] | select(.metadata.name == $n) | .status.addresses[] | select(.type == "InternalIP" or .type == "ExternalIP") | .address' <<<"$nodes")
    cidrs=$(jq -r --arg n "$p" '.items[] | select(.metadata.name == $n) | ((.spec.podCIDRs // []) + [.spec.podCIDR // empty]) | unique[]' <<<"$nodes")
    [ -n "$ips" ] || die "peer $p has no address"
    for ip in $ips; do rules+="IN -s $ip -j DROP"$'\n'"OUT -d $ip -j DROP"$'\n'; done
    # the peer's kubelet port, probed from the node during the cut: proves the cut holds (lib/netcut.sh)
    probes+="${probes:+ }$(head -1 <<<"$ips"):10250"
    for c in $cidrs; do rules+="FWD -s $c -j DROP"$'\n'"FWD -d $c -j DROP"$'\n'"IN -s $c -j DROP"$'\n'"OUT -d $c -j DROP"$'\n'; done
  done
fi
# every token of a rule is an address, a CIDR, an option or a fixed word: nothing else reaches iptables
while read -r line; do
  [ -z "$line" ] || [[ "$line" =~ ^(IN|OUT|FWD)(\ (!|-[a-z]|--?[a-z]+|lo|DROP|[0-9a-f:.]+(/[0-9]+)?))+$ ]] || die "unexpected rule: $line"
done <<<"$rules"

log "plan: cut node $NODE ($wl) from ${SCOPE/sql-peers/the SQL nodes $PEERS} for ${SECONDS_CUT}s; rules in the node's network namespace:"
printf '%s' "$rules" | sed 's/^/  /' >&2; echo >&2
[ -z "$probes" ] || log "probes during the cut (must NOT connect): $probes"
if [ "$ASSUME_YES" != 1 ]; then log "DRY RUN: nothing changed (add --yes to cut)"; exit 0; fi

name="netcut-n-$(printf '%s' "$NODE" | tr -c 'a-z0-9-' '-' | cut -c1-30 | sed 's/-*$//')-$(epoch)"
netcut_run "$name" "$NODE" host "$SECONDS_CUT" "$rules" "" "" "node/$NODE" "$probes"
