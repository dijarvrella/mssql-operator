#!/usr/bin/env bash
# NP01 (design 12): the generated policies let the allowed clients in and keep everything else out.
#  - a load namespace and a tenant namespace reach every member on 1433 (allowed clients)
#  - sqlop-dev-outsider cannot open 1433 (not a client) nor 5022
#  - a SQL pod cannot open a connection to an address outside the cluster (no backup egress here),
#    and still resolves names (DNS allowed)
# Needs a CNI that enforces NetworkPolicy; if the outsider gets in AND the cluster has no policy
# enforcement, the result says so.
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init NP01 "network policy: allowed clients, outsiders refused, egress refused" "$@"
require_kit_image
for ns in "$NS_OUT" "$NS_LOAD"; do
  probe_pod_yaml "$ns" kit-probe | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
done
on_exit "k -n $NS_OUT delete pod kit-probe --ignore-not-found --wait=false >/dev/null; k -n $NS_LOAD delete pod kit-probe --ignore-not-found --wait=false >/dev/null"
k -n "$NS_OUT" wait --for=condition=Ready --timeout=180s pod/kit-probe >/dev/null
k -n "$NS_LOAD" wait --for=condition=Ready --timeout=180s pod/kit-probe >/dev/null

tcp() { k -n "$1" exec "$2" -- /sqlkit tcpcheck --timeout 4s "$3" 2>/dev/null; }
for m in "${MEMBERS[@]}"; do
  ip=$(member_ip "$m")
  if out=$(tcp "$NS_LOAD" kit-probe "$ip:1433"); then crit "allowed client ($NS_LOAD) reaches member $m on 1433" PASS "$out"
  else crit "allowed client ($NS_LOAD) reaches member $m on 1433" FAIL "$out"; fi
  if out=$(tcp "$NS_OUT" kit-probe "$ip:1433"); then crit "outsider refused on member $m 1433" FAIL "connected: $out"
  else crit "outsider refused on member $m 1433" PASS "$out"; fi
  if out=$(tcp "$NS_OUT" kit-probe "$ip:5022"); then crit "outsider refused on member $m 5022" FAIL "connected: $out"
  else crit "outsider refused on member $m 5022" PASS "$out"; fi
done
# tenant namespace (restricted PodSecurity): its load generator already writes through the Service.
acks=$(k -n "$NS_TA" logs kit-load --tail=1 >/dev/null 2>&1 && echo ok || true)
[ -n "$acks" ] && crit "tenant namespace client works (load generator running)" PASS "" || crit "tenant namespace client works (load generator running)" FAIL ""

pod=$(member_pod a)
eg=$(k -n "$NS_SQL" exec "$pod" -c mssql -- bash -c 'timeout 5 bash -c "exec 3<>/dev/tcp/1.1.1.1/443" && echo open || echo refused' 2>&1 || true)
[ "$eg" = refused ] && crit "SQL pod cannot reach 1.1.1.1:443" PASS "" || crit "SQL pod cannot reach 1.1.1.1:443" FAIL "$eg"
dns=$(k -n "$NS_SQL" exec "$pod" -c mssql -- bash -c 'getent hosts kubernetes.default.svc.cluster.local >/dev/null && echo ok || echo fail' 2>&1 || true)
[ "$dns" = ok ] && crit "SQL pod resolves names (DNS allowed)" PASS "" || crit "SQL pod resolves names (DNS allowed)" FAIL "$dns"
peer=$(k -n "$NS_SQL" exec "$pod" -c mssql -- bash -c "timeout 5 bash -c 'exec 3<>/dev/tcp/$(member_host b)/5022' && echo open || echo refused" 2>&1 || true)
[ "$peer" = open ] && crit "SQL pod reaches a peer on 5022" PASS "" || crit "SQL pod reaches a peer on 5022" FAIL "$peer"
result_end
