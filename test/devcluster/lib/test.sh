#!/usr/bin/env bash
# shellcheck shell=bash
# Prelude of every test script: preflight, result file, fault-injection helpers.
# shellcheck source=lib/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
# shellcheck source=lib/result.sh
source "$KIT_DIR/lib/result.sh"
# shellcheck source=lib/kitpods.sh
source "$KIT_DIR/lib/kitpods.sh"

NETSHOOT_IMAGE="${NETSHOOT_IMAGE:-docker.io/nicolaka/netshoot@sha256:a20c2531bf35436ed3766cd6cfe89d352b050ccc4d7005ce6400adf97503da1b}" # v0.13
STEADY_SECONDS="${STEADY_SECONDS:-20}"
CONVERGE_SECONDS="${CONVERGE_SECONDS:-900}"
CLEANUPS=()

test_init() { # test_init TID TITLE "$@"
  local tid="$1" title="$2"; shift 2
  kit_init "$@"
  result_begin "$tid" "$title"
  trap 'run_cleanups' EXIT
}

on_exit() { CLEANUPS+=("$*"); }
run_cleanups() {
  trap - ERR
  local i
  for (( i=${#CLEANUPS[@]}-1; i>=0; i-- )); do eval "${CLEANUPS[$i]}" || log "cleanup failed: ${CLEANUPS[$i]}"; done
  CLEANUPS=()
  stop_samplers
  return 0
}

# require_load: the load generators and the watcher must be running (they hold the ledgers).
require_load() {
  local np
  for np in "$NS_SQL/kit-watch" "$NS_LOAD/kit-load" "$NS_TA/kit-load" "$NS_TB/kit-load"; do
    [ "$(k -n "${np%/*}" get pod "${np#*/}" -o jsonpath='{.status.phase}' 2>/dev/null)" = Running ] ||
      result_skip "$np is not running: start it with test/devcluster/load.sh --kubeconfig $KUBECONFIG_FILE --context $CONTEXT start"
  done
}

# require_converged: a test starts only from a healthy tier.
require_converged() {
  local s
  s=$(wait_converged 300) || result_skip "the tier is not healthy before the test (${s}s): $(groups_json | jq -c '[.[] | select(.phase != "Healthy" or .blocked != null) | {name, phase, blocked}]')"
}

steady() { log "steady state ${1:-$STEADY_SECONDS}s"; sleep "${1:-$STEADY_SECONDS}"; }

# evaluate FROM TO AFFECTED LIMIT [EXPECT_BLIND]: criteria 1-3 for the window.
evaluate() {
  crit_no_two_primaries "$1" "$2" "${5:-}"
  crit_no_lost_writes "$1" "$2"
  if [ -n "$4" ]; then crit_outage "$3" "$4"; fi
}

# ---- network cuts ---------------------------------------------------------------------------------
# NetworkPolicy only ADDS allows: it cannot take away what the operator's generated policies allow,
# and Calico (like kube-network-policies in kind) keeps established flows. A cut that must also stop
# an existing replication or probe connection therefore runs iptables INSIDE the target pod's network
# namespace, from a short-lived privileged pod (hostPID) on the target's node in namespace
# sqlop-dev-chaos (PodSecurity "privileged"). Rights: create privileged pods with hostPID there and
# exec into them. Opt-in with --allow-privileged.

require_privileged() {
  [ "$ALLOW_PRIVILEGED" = 1 ] || result_skip "needs a privileged pod on the member's node (iptables in the pod network namespace); re-run with --allow-privileged (owner decision: docs/dev-cluster-testing.md)"
}

# require_own_operator: a test that kills or fences the operator runs only on the kit's own operator,
# unless --allow-shared-operator-faults is given (on oms-dev the kit uses sqlop-system's operator, which
# also manages the rehearsal's new tier in namespace sqlop).
require_own_operator() {
  [ "$OP_EXISTING" != 1 ] || [ "$ALLOW_SHARED_OP_FAULTS" = 1 ] ||
    result_skip "the kit uses an operator it did not install ($NS_OP/$OP_DEPLOY), which other tiers share; re-run with --allow-shared-operator-faults to act on it"
}

# netcut_pod NODE: the privileged helper pod on NODE (created once per node).
netcut_pod() {
  local node="$1" name
  name="kit-netcut-$(printf '%s' "$node" | tr -c 'a-z0-9-' '-' | cut -c1-40 | sed 's/-*$//')"
  if ! k -n "$NS_CHAOS" get pod "$name" >/dev/null 2>&1; then
    cat <<EOF | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
apiVersion: v1
kind: Pod
metadata:
  name: $name
  namespace: $NS_CHAOS
  labels: {$KIT_LABEL_KEY: $KIT_LABEL_VAL, sqlop-devkit/component: netcut}
spec:
  nodeName: $node
  hostPID: true
  restartPolicy: Never
  # minutes, not hours: a helper left behind by a killed test disappears on its own
  activeDeadlineSeconds: 900
  tolerations: [{operator: Exists}]
  terminationGracePeriodSeconds: 1
  containers:
  - name: netcut
    image: $NETSHOOT_IMAGE
    command: [sleep, "900"]
    securityContext: {privileged: true}
    resources: {requests: {cpu: 10m, memory: 16Mi}, limits: {memory: 128Mi}}
EOF
    k -n "$NS_CHAOS" wait --for=condition=Ready --timeout=180s pod/"$name" >/dev/null
  fi
  echo "$name"
}

# netns_exec NS POD PROCESS_PATTERN SCRIPT: run SCRIPT (sh) inside the network namespace of POD.
netns_exec() {
  local ns="$1" pod="$2" pat="$3" script="$4" node uid helper
  node=$(k -n "$ns" get pod "$pod" -o jsonpath='{.spec.nodeName}')
  uid=$(k -n "$ns" get pod "$pod" -o jsonpath='{.metadata.uid}')
  helper=$(netcut_pod "$node")
  k -n "$NS_CHAOS" exec "$helper" -- sh -c '
    uid="$1"; u2=$(echo "$uid" | tr - _); pat="$2"; pid=""
    for p in $(pgrep -f "$pat"); do
      if grep -qE "$uid|$u2" /proc/$p/cgroup 2>/dev/null; then pid=$p; break; fi
    done
    [ -n "$pid" ] || { echo "no process matching $pat in pod $uid" >&2; exit 1; }
    nsenter -t "$pid" -n sh -c "$3"' _ "$uid" "$pat" "$script"
}

# netcut_add NS POD PATTERN RULES: RULES are iptables arguments for chain KITIN/KITOUT lines,
# e.g. "KITIN -s 10.0.0.5 -p tcp --dport 5022 -j DROP".
netcut_add() {
  local ns="$1" pod="$2" pat="$3"; shift 3
  local script='iptables -N KITIN 2>/dev/null; iptables -N KITOUT 2>/dev/null;
    iptables -C INPUT -j KITIN 2>/dev/null || iptables -I INPUT 1 -j KITIN;
    iptables -C OUTPUT -j KITOUT 2>/dev/null || iptables -I OUTPUT 1 -j KITOUT;'
  local r
  for r in "$@"; do script+=" iptables -A $r;"; done
  script+=' iptables -S KITIN; iptables -S KITOUT'
  state_put "cut.$pod" "$(k -n "$ns" get pod "$pod" -o jsonpath='{.metadata.uid}')"
  netns_exec "$ns" "$pod" "$pat" "$script" >> "$RES_DIR/netcut.log" 2>&1
  note "network cut on $ns/$pod: $*"
}

netcut_clear() { # netcut_clear NS POD PATTERN
  if netns_exec "$1" "$2" "$3" 'iptables -F KITIN 2>/dev/null; iptables -F KITOUT 2>/dev/null; true' >> "$RES_DIR/netcut.log" 2>&1; then
    state_del "cut.$2"
    note "network cut on $1/$2 removed"
  else
    note "network cut on $1/$2 NOT confirmed removed: run test/devcluster/cleanup.sh"
  fi
}

# ---- node access (kind only) ----------------------------------------------------------------------
node_power() { # node_power NODE stop|start
  case "$NODE_ACCESS" in
    kind) docker "$2" "$1" >/dev/null ;;
    *) return 1 ;;
  esac
}

# ---- SQL on a member through exec (sa from the container's own environment; never printed) ---------
member_sql() { # member_sql MEMBER "T-SQL": prints rows as tab-separated text
  k -n "$NS_SQL" exec "$(member_pod "$1")" -c mssql -- bash -c '
    s=/opt/mssql-tools18/bin/sqlcmd; [ -x "$s" ] || s=/opt/mssql-tools/bin/sqlcmd
    SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" "$s" -S localhost -U sa -C -b -h -1 -W -s "	" -Q "SET NOCOUNT ON; $1"' _ "$2"
}

# restore_no_primary: dev-only manual recovery of groups that nobody is primary for, following the
# operator's own Blocked message (design 13.4 wording rule: "Manual recovery: on <member> ..."):
# FORCE_FAILOVER_ALLOW_DATA_LOSS on the member the operator names (highest last_hardened_lsn it
# read), then SET (ROLE = SECONDARY) and SET HADR RESUME on the others, repeated for up to 60 s while a
# secondary is not SYNCHRONIZED. Only for Blocked NoPrimary where EVERY member answered.
restore_no_primary() {
  local g ag db best msg m i st
  for g in $(groups_json | jq -r '.[] | select(.blocked == "NoPrimary") | .name'); do
    ag=$(k -n "$NS_SQL" get sqldatabasegroup "$g" -o jsonpath='{.status.availabilityGroupName}')
    db=$(k -n "$NS_SQL" get sqldatabasegroup "$g" -o jsonpath='{.spec.databaseName}')
    msg=$(k -n "$NS_SQL" get sqldatabasegroup "$g" -o json | jq -r '(.status.conditions // [])[] | select(.type == "Blocked") | .message')
    case "$msg" in *"Nobody is primary: every member answered"*) ;; *) note "restore: $g not restored: not every member answered ($msg)"; continue ;; esac
    best=$(sed -nE 's/.*Manual recovery: on ([a-z0-9]+) \(.*/\1/p' <<<"$msg")
    [ -n "$best" ] || { note "restore: $g: no member named in the Blocked message"; continue; }
    note "restore: $g ($ag) FORCE_FAILOVER_ALLOW_DATA_LOSS on $best, as the operator's message says: ${msg##*Local last_hardened_lsn read now: }"
    member_sql "$best" "EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes'; ALTER AVAILABILITY GROUP [$ag] FORCE_FAILOVER_ALLOW_DATA_LOSS;" >/dev/null
    for i in 1 2 3 4 5 6; do
      sleep 10
      for m in "${MEMBERS[@]}"; do
        [ "$m" = "$best" ] && continue
        member_sql "$m" "EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes';
          IF EXISTS (SELECT 1 FROM sys.dm_hadr_availability_replica_states ars JOIN sys.availability_groups ag ON ag.group_id = ars.group_id
            WHERE ars.is_local = 1 AND ag.name = N'$ag' AND ars.role_desc = N'RESOLVING') ALTER AVAILABILITY GROUP [$ag] SET (ROLE = SECONDARY);
          IF EXISTS (SELECT 1 FROM sys.dm_hadr_database_replica_states WHERE is_local = 1 AND database_id = DB_ID(N'$db')
            AND synchronization_state_desc <> N'SYNCHRONIZED') ALTER DATABASE [$db] SET HADR RESUME;" >/dev/null 2>>"$RES_DIR/restore.stderr" ||
          note "restore: $m: SET ROLE/RESUME for $g failed (round $i, see restore.stderr)"
      done
      st=$(k -n "$NS_SQL" get sqldatabasegroup "$g" -o json | jq -r '[.status.replicas[]? | "\(.member)=\(.role)/\(.synchronizationState)"] | join(" ")')
      [[ "$st" != *"NOT SYNCHRONIZING"* && "$st" != *SYNCHRONIZING* ]] && break
    done
    note "restore: $g after restore: $st"
  done
  return 0
}
