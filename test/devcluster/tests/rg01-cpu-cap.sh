#!/usr/bin/env bash
# RG01 (design 15, SQLOP-14): a Resource Governor CPU cap holds under a CPU burn. kit-charlie (tenant
# login, sqlop-dev-tenant-b) is put in class "capped" (pool rgp_kit_capped, CAP_CPU_PERCENT 20) as
# deploy/dev/resource-governor does; 4 sessions burn CPU as that login for 60 s; the pool's CPU use
# on the primary must stay at or below the cap (+5 points tolerance). SKIPs while the installed CRD
# has no spec.resourceGovernor.
set -euo pipefail
source "$(dirname "$0")/../lib/test.sh"
test_init RG01 "Resource Governor CPU cap under a CPU burn" "$@"
feature_resource_governor || result_skip "the installed CRD has no spec.resourceGovernor (Resource Governor not in this build)"
require_load; require_converged; require_kit_image
k -n "$NS_SQL" patch sqlinstanceset "$SET" --type=merge -p '{"spec":{"resourceGovernor":{"enabled":true,
  "stages":{"capCPU":true,"perQueryLimits":false,"requestsAtOnce":false},
  "pools":[{"name":"rgp_kit_default","capCPUPercent":100},{"name":"rgp_kit_capped","capCPUPercent":20}],
  "classes":[{"name":"standard","pool":"rgp_kit_default"},{"name":"capped","pool":"rgp_kit_capped"}],"defaultClass":"standard"}}}' >/dev/null
k -n "$NS_SQL" patch sqldatabasegroup kit-charlie --type=merge -p '{"spec":{"resourceClass":"capped"}}' >/dev/null
note "Resource Governor configured; waiting for it on every member"
sleep 60
p=$(groups_json | jq -r '.[] | select(.name == "kit-charlie") | .primary')
cls=$(member_sql "$p" "SELECT p.name FROM sys.dm_exec_sessions s JOIN sys.dm_resource_governor_workload_groups g ON g.group_id = s.group_id JOIN sys.dm_resource_governor_resource_pools p ON p.pool_id = g.pool_id WHERE s.login_name LIKE N'oms_kit_charlie%'" 2>/dev/null | sort -u | tr '\n' ' ' || true)
note "pools of the tenant login's sessions on $p: $cls"
cpu() { member_sql "$p" "SELECT total_cpu_usage_ms FROM sys.dm_resource_governor_resource_pools WHERE name = N'rgp_kit_capped'" | tr -d '\r '; }
sched=$(member_sql "$p" "SELECT COUNT(*) FROM sys.dm_os_schedulers WHERE status = N'VISIBLE ONLINE'" | tr -d '\r ')
c0=$(cpu); t0=$(epoch)
# the load generator of tenant b has the tenant Secret at /creds: burn from there
k -n "$NS_TB" exec kit-load -- /sqlkit burn --target "name=kit-charlie,secretDir=/creds" --sessions 4 --duration 60s > "$RES_DIR/burn.json" 2>&1 || true
c1=$(cpu); t1=$(epoch)
if [ -z "$c0" ] || [ -z "$c1" ]; then
  crit "pool rgp_kit_capped exists on the primary" FAIL "no such pool on $p"
else
  pct=$(( (c1 - c0) * 100 / ((t1 - t0) * 1000 * sched) ))
  [ "$pct" -le 25 ] && crit "capped pool CPU <= 20 % (+5)" PASS "${pct}% of $sched schedulers over $((t1 - t0)) s" ||
    crit "capped pool CPU <= 20 % (+5)" FAIL "${pct}% of $sched schedulers"
fi
k -n "$NS_SQL" patch sqldatabasegroup kit-charlie --type=json -p '[{"op":"remove","path":"/spec/resourceClass"}]' >/dev/null || true
crit_converges "$CONVERGE_SECONDS"
result_end
