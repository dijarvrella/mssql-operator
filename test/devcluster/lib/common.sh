#!/usr/bin/env bash
# shellcheck shell=bash
# Shared code of the dev-cluster test kit (SQLOP-15). Sourced by every script; never run directly.
#
# Every script takes --context <kube context> (required: the current context is never used) and
# calls kit_init, which runs the preflight (lib/preflight.sh) before anything touches a cluster.

# -E: the ERR trap of lib/result.sh also fires inside functions, so a broken test still writes its result.
set -Eeuo pipefail

KIT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO_DIR="$(cd "$KIT_DIR/../.." && pwd)"

# The operator's API group: the ONLY place the kit spells it. Every apiVersion, label, annotation
# and CRD name below is derived from it.
API_GROUP=sqlop.digitaldisruptors.tech
API_VERSION="$API_GROUP/v1alpha1"
L_MEMBER="$API_GROUP/member"
L_INSTANCE_SET="$API_GROUP/instance-set"
L_ROLE="$API_GROUP/role"
L_GROUP="$API_GROUP/group"
A_CONFIRM_DELETE="$API_GROUP/confirm-delete"
A_MOVE_PRIMARY_TO="$API_GROUP/move-primary-to"
CRD_SETS="sqlinstancesets.$API_GROUP"
CRD_GROUPS="sqldatabasegroups.$API_GROUP"
CRD_MOVES="sqldatabasemoves.$API_GROUP"
# The group before the 2026-11-18 rename: must not exist on a cluster the kit installs into either.
# Spelled in two parts so a repository-wide search for the old name finds only real leftovers.
OLD_API_GROUP="sqlop.squiderp"".net"
# The production operator's API group (v0.46): a cluster with any of its CRDs is refused. Spelled in
# two parts for the same reason (CI greps the code for the old group names).
PROD_OPERATOR_GROUP="sql.mssql.microsoft"".com"

# Names fixed by deploy/dev (keep in sync).
# The kit's OWN operator namespace. The kit installs its operator there only when no operator of this
# repository runs anywhere on the cluster (install.sh); otherwise it uses the existing one.
NS_OP_KIT=sqlop-dev-system
# The namespace and Deployment of the operator the kit USES: the kit's own, or an existing install
# (e.g. sqlop-system on oms-dev). Set by kit_init from the install record; never from the environment.
NS_OP=$NS_OP_KIT
OP_DEPLOY=mssql-operator-controller-manager
# 1 when the operator the kit uses is NOT the kit's own (install record operatorExisting=1).
OP_EXISTING=0
NS_SQL=sqlop-dev
NS_LOAD=sqlop-dev-load
NS_OUT=sqlop-dev-outsider
NS_TA=sqlop-dev-tenant-a
NS_TB=sqlop-dev-tenant-b
NS_CHAOS=sqlop-dev-chaos
KIT_NAMESPACES=("$NS_SQL" "$NS_TA" "$NS_TB" "$NS_LOAD" "$NS_OUT" "$NS_CHAOS" "$NS_OP_KIT")
SET=dev
MEMBERS=(a b c)
SA_SECRET=sqlop-dev-sa
KIT_LABEL_KEY=app.kubernetes.io/part-of
KIT_LABEL_VAL=sqlop-devkit
KIT_SELECTOR="$KIT_LABEL_KEY=$KIT_LABEL_VAL"
# group name -> database name, and which load generator writes to it
declare -A GROUP_DB=(
  [kit-alpha]=KIT_Alpha
  [kit-bravo-shop]=KIT_Bravo-Shop
  [kit-charlie]=KIT_Charlie
  [kit-delta-long-name-0123456789-0123456789-0123456789-012345]=KIT_Delta_Long_Name_0123456789_0123456789_0123456789_01234567
  [kit-echo]=KIT_Echo
  [kit-foxtrot]=KIT_Foxtrot
)
KIT_GROUPS=(kit-alpha kit-bravo-shop kit-charlie kit-delta-long-name-0123456789-0123456789-0123456789-012345 kit-echo kit-foxtrot)
declare -A GROUP_PREFERRED=(
  [kit-alpha]=a [kit-bravo-shop]=a [kit-charlie]=b
  [kit-delta-long-name-0123456789-0123456789-0123456789-012345]=b [kit-echo]=c [kit-foxtrot]=c
)
# load generator pods: <namespace>/<pod>
declare -A GROUP_LOADER=(
  [kit-alpha]="$NS_TA/kit-load"
  [kit-charlie]="$NS_TB/kit-load"
  [kit-bravo-shop]="$NS_LOAD/kit-load"
  [kit-delta-long-name-0123456789-0123456789-0123456789-012345]="$NS_LOAD/kit-load"
  [kit-echo]="$NS_LOAD/kit-load"
  [kit-foxtrot]="$NS_LOAD/kit-load"
)

CONTEXT=""
KUBECONFIG_FILE=""
RESULTS_ROOT="${RESULTS_ROOT:-$REPO_DIR/_out/devcluster/results}"
KIT_IMAGE="${KIT_IMAGE:-}"
# Safety switches are FLAGS only: an inherited environment can never turn them on or loosen the
# preflight, because they are reset here whatever the environment says.
ALLOW_PRIVILEGED=0      # --allow-privileged: privileged fault-injection pods
ALLOW_EXEC_FILL=0       # --allow-exec-fill: fill a SQL data volume through exec
NODE_ACCESS=none        # --node-access kind: docker stop/start of kind node containers
ASSUME_UNPLANNED=0      # --assume-unplanned: treat unplanned failover as built (SQLOP-6 signal)
ALLOW_SHARED_OP_FAULTS=0 # --allow-shared-operator-faults: T08/T13 may act on an operator the kit did not install
# Set only by preflight() in this process, for exactly the context and server it verified; never
# taken from the environment.
unset KIT_PREFLIGHT_CONTEXT KIT_PREFLIGHT_SERVER KIT_PREFLIGHT_KUBECONFIG KIT_PREFLIGHT_KNOWN_DEV
ASSUME_YES=0
KIT_ARGS=()

log() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }
# RFC3339 UTC with milliseconds where date supports %N (GNU), whole seconds otherwise (BSD/macOS).
if [ "$(date +%N)" = N ]; then now() { date -u +%Y-%m-%dT%H:%M:%SZ; }; else now() { date -u +%Y-%m-%dT%H:%M:%S.%3NZ; }; fi
epoch() { date -u +%s; }

# k runs kubectl with the kubeconfig and context given with --kubeconfig/--context, never the
# current ones, and only after the preflight passed IN THIS PROCESS for exactly that context: a
# helper called from a hand-sourced lib/*.sh without kit_init refuses instead of using whatever the
# current context is. A request timeout is set for plain reads only.
k() {
  if [ -z "${CONTEXT:-}" ] || [ -z "${KUBECONFIG_FILE:-}" ]; then
    printf 'REFUSED: kubectl without --context and --kubeconfig (call kit_init first)\n' >&2; return 90
  fi
  if [ "${KIT_PREFLIGHT_CONTEXT:-}" != "$CONTEXT" ] || [ "${KIT_PREFLIGHT_KUBECONFIG:-}" != "$KUBECONFIG_FILE" ] || [ -z "${KIT_PREFLIGHT_SERVER:-}" ]; then
    printf 'REFUSED: the preflight has not passed in this process for context %s\n' "$CONTEXT" >&2; return 90
  fi
  local verb="" a
  for a in "$@"; do case "$a" in -*) ;; *) verb=$a; break ;; esac; done
  case "$verb" in
    get|describe|top|api-resources|version) kubectl --kubeconfig "$KUBECONFIG_FILE" --context "$CONTEXT" --request-timeout=30s "$@" ;;
    *) kubectl --kubeconfig "$KUBECONFIG_FILE" --context "$CONTEXT" "$@" ;;
  esac
}

usage_common() {
  cat >&2 <<EOF
common options:
  --kubeconfig FILE     kubeconfig holding ONLY the dev cluster (required)
  --context NAME        kube context in that file (required; the current context is never used)
  --results DIR         where results go (default _out/devcluster/results)
  --kit-image IMAGE     sqlkit image (default from the install record)
  --allow-privileged    allow privileged fault-injection pods (network cuts)
  --allow-exec-fill     allow filling a SQL data volume through exec (disk pressure)
  --allow-shared-operator-faults
                        let T08/T13 kill or fence an operator the kit did not install (e.g. sqlop-system)
  --node-access MODE    none | kind (stop/start kind node containers with docker)
  --assume-unplanned    treat unplanned failover (SQLOP-6) as built
  --yes                 act (tests/restore.sh); teardown needs --yes-delete --confirm-context <ctx>
EOF
}

# parse_common consumes the common options and leaves the rest in KIT_ARGS.
parse_common() {
  while [ $# -gt 0 ]; do
    case "$1" in
      --context) CONTEXT="${2:-}"; shift 2 ;;
      --context=*) CONTEXT="${1#*=}"; shift ;;
      --kubeconfig) KUBECONFIG_FILE="${2:-}"; shift 2 ;;
      --assume-unplanned) ASSUME_UNPLANNED=1; shift ;;
      --results) RESULTS_ROOT="$2"; shift 2 ;;
      --kit-image) KIT_IMAGE="$2"; shift 2 ;;
      --allow-privileged) ALLOW_PRIVILEGED=1; shift ;;
      --allow-shared-operator-faults) ALLOW_SHARED_OP_FAULTS=1; shift ;;
      --allow-exec-fill) ALLOW_EXEC_FILL=1; shift ;;
      --node-access) NODE_ACCESS="$2"; shift 2 ;;
      --yes) ASSUME_YES=1; shift ;;
      -h|--help) usage_common; exit 0 ;;
      *) KIT_ARGS+=("$1"); shift ;;
    esac
  done
}

# kit_init: parse, preflight, and load the install record (kit image).
kit_init() {
  parse_common "$@"
  [ -n "$CONTEXT" ] || { usage_common; die "--context is required"; }
  [ -n "$KUBECONFIG_FILE" ] || { usage_common; die "--kubeconfig is required (a file holding only the dev cluster)"; }
  [ -r "$KUBECONFIG_FILE" ] || die "kubeconfig $KUBECONFIG_FILE is not readable"
  KUBECONFIG_FILE=$(cd "$(dirname "$KUBECONFIG_FILE")" && pwd)/$(basename "$KUBECONFIG_FILE")
  # shellcheck source=lib/preflight.sh
  source "$KIT_DIR/lib/preflight.sh"
  preflight "$CONTEXT"
  if [ -z "$KIT_IMAGE" ]; then
    KIT_IMAGE=$(k -n "$NS_SQL" get configmap sqlop-devkit-install -o jsonpath='{.data.kitImage}' 2>/dev/null || true)
  fi
  # The operator the kit uses, as install.sh recorded it (an install before SQLOP-18 has no record: the
  # kit's own operator in NS_OP_KIT).
  local opns opdep
  opns=$(k -n "$NS_SQL" get configmap sqlop-devkit-install -o jsonpath='{.data.operatorNamespace}' 2>/dev/null || true)
  opdep=$(k -n "$NS_SQL" get configmap sqlop-devkit-install -o jsonpath='{.data.operatorDeployment}' 2>/dev/null || true)
  if [ -n "$opns" ]; then
    [[ "$opns" =~ ^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$ ]] || die "install record names an invalid operator namespace"
    [[ "$opdep" =~ ^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$ ]] || die "install record names an invalid operator Deployment"
    NS_OP=$opns OP_DEPLOY=$opdep
    [ "$(k -n "$NS_SQL" get configmap sqlop-devkit-install -o jsonpath='{.data.operatorExisting}' 2>/dev/null || true)" != 1 ] || OP_EXISTING=1
    # a record naming another namespace than the kit's own is an existing operator, whatever the flag says
    [ "$opns" = "$NS_OP_KIT" ] || OP_EXISTING=1
  fi
}

# operator_deployments: every Deployment of THIS operator on the cluster, as namespace/name/serviceAccount
# lines: label app.kubernetes.io/name=mssql-operator, or a container image named mssql-operator (the old
# operator's image is sql-on-k8s-operator and does not match). KIT=1 marks the kit's own (kit label).
# Fails (non-zero) when the Deployments cannot be listed or parsed; never prints a partial list.
operator_deployments() {
  local all
  all=$(k get deploy -A -o json) || return 1
  jq -e '.items | type == "array"' >/dev/null 2>&1 <<<"$all" || return 1
  jq -r --arg kl "$KIT_LABEL_KEY" --arg kv "$KIT_LABEL_VAL" '.items[]
    | select((.metadata.labels["app.kubernetes.io/name"] == "mssql-operator")
        or ([.spec.template.spec.containers[].image] | any(test("(^|/)mssql-operator(@|:|$)"))))
    | "\(.metadata.namespace)/\(.metadata.name)/\(.spec.template.spec.serviceAccountName // "default")/\(if .metadata.labels[$kl] == $kv then "KIT=1" else "KIT=0" end)"' <<<"$all"
}

require_kit_image() { [ -n "$KIT_IMAGE" ] || die "no sqlkit image: pass --kit-image or install with test/devcluster/install.sh"; }

member_pod() { echo "sqlop-$SET-$1-0"; }
member_host() { echo "sqlop-$SET-$1-0.sqlop-$SET-hadr.$NS_SQL.svc.cluster.local"; }
member_node() { k -n "$NS_SQL" get pod "$(member_pod "$1")" -o jsonpath='{.spec.nodeName}' 2>/dev/null || true; }
member_ip() { k -n "$NS_SQL" get pod "$(member_pod "$1")" -o jsonpath='{.status.podIP}' 2>/dev/null || true; }
group_service_host() { echo "sql-$1.$NS_SQL.svc.cluster.local"; }

# groups_json: the groups' current status, compact.
groups_json() {
  k -n "$NS_SQL" get sqldatabasegroups -o json | jq -c '[.items[] | {name: .metadata.name, phase: .status.phase,
    primary: .status.primary, endpoint: .status.endpointTarget, generation: .status.generation,
    blocked: ((.status.conditions // []) | map(select(.type == "Blocked" and .status == "True")) | .[0].reason // null),
    move: ((.status.conditions // []) | map(select(.type == "PlannedMove")) | .[0] | if . then {status, reason} else null end),
    logins: ((.status.conditions // []) | map(select(.type == "LoginsReady")) | .[0].status // null),
    synced: (((.status.replicas // []) | length) >= 2 and ((.status.replicas // []) | all(.joined == true and (.role == "PRIMARY" or .synchronizationState == "SYNCHRONIZED"))))}]'
}

# groups_with_primary_on MEMBER: names of the groups whose recorded primary is MEMBER.
groups_with_primary_on() { groups_json | jq -r --arg m "$1" '.[] | select(.primary == $m) | .name'; }

# member_with_most_primaries / member_without_primaries
member_with_most_primaries() {
  groups_json | jq -r '[.[] | .primary // empty] | group_by(.) | map({m: .[0], n: length}) | sort_by(-.n) | .[0].m // empty'
}
member_without_primaries() {
  local p m
  p=$(groups_json | jq -r '[.[] | .primary // empty] | unique | join(" ")')
  for m in "${MEMBERS[@]}"; do
    case " $p " in *" $m "*) ;; *) echo "$m"; return 0 ;; esac
  done
  return 0
}

# wait_converged TIMEOUT_SECONDS: every kit group Healthy (not Blocked) and the set Ready.
# Prints the seconds it took; returns 1 on timeout.
wait_converged() {
  local timeout="$1" start; start=$(epoch)
  while :; do
    local setp bad
    setp=$(k -n "$NS_SQL" get sqlinstanceset "$SET" -o jsonpath='{.status.phase}' 2>/dev/null || true)
    # "Healthy" by phase, or effectively healthy: not Blocked, an address, every replica joined and
    # SYNCHRONIZED. The second form exists because the phase can stay "Blocked" after the Blocked
    # condition cleared (defect D2 in docs/dev-cluster-testing.md); T00 reports the phase itself.
    bad=$(groups_json 2>/dev/null | jq -r '[.[] | select((.phase == "Healthy" or (.blocked == null and (.endpoint // "") != "" and .synced)) | not)] | length' 2>/dev/null || echo 99)
    if [ "$setp" = Ready ] && [ "$bad" = 0 ]; then
      echo $(( $(epoch) - start )); return 0
    fi
    if [ $(( $(epoch) - start )) -ge "$timeout" ]; then
      echo $(( $(epoch) - start )); return 1
    fi
    sleep 5
  done
}

# feature detection: tests for features that are not built yet SKIP with a clear message.
feature_planned_moves() {
  local args flag
  args=$(k -n "$NS_OP" get deploy "$OP_DEPLOY" -o jsonpath='{.spec.template.spec.containers[0].args}' 2>/dev/null || true)
  flag=$(k -n "$NS_SQL" get sqlinstanceset "$SET" -o jsonpath='{.spec.failover.plannedMoves}' 2>/dev/null || true)
  [[ "$args" == *"--allow-planned-moves=true"* ]] && [ "$flag" = true ]
}
feature_automatic_resync() {
  k -n "$NS_OP" get deploy "$OP_DEPLOY" -o jsonpath='{.spec.template.spec.containers[0].args}' 2>/dev/null |
    grep -q -- '--allow-automatic-resync=true'
}
# Unplanned failover and fencing (SQLOP-6) are not built: detected by the fence agent's condition
# on the set or forced with --assume-unplanned once SQLOP-6 documents another signal.
feature_unplanned_failover() {
  [ "$ASSUME_UNPLANNED" = 1 ] && return 0
  k -n "$NS_SQL" get sqlinstanceset "$SET" -o json 2>/dev/null | jq -e '(.status.conditions // []) | any(.type == "FenceAgent")' >/dev/null
}
feature_resource_governor() {
  k get crd "$CRD_SETS" -o json 2>/dev/null |
    jq -e '.spec.versions[] | select(.name == "v1alpha1") | .schema.openAPIV3Schema.properties.spec.properties | has("resourceGovernor")' >/dev/null
}
feature_move_controller() { k get crd "$CRD_MOVES" >/dev/null 2>&1; }

# ---- kit state: what the kit changed outside its own pods, so cleanup can undo exactly that --------
# ConfigMap sqlop-devkit-state in the SQL namespace. Keys: cordon.<node> (the KIT cordoned it),
# cut.<pod> (an iptables cut was put into that pod's network namespace; value = pod UID),
# fill.<pod> (a fill file was written into that SQL pod's volume; value = pod UID).
STATE_CM=sqlop-devkit-state
state_put() {
  if ! k -n "$NS_SQL" get configmap "$STATE_CM" >/dev/null 2>&1; then
    k -n "$NS_SQL" create configmap "$STATE_CM" --dry-run=client -o yaml |
      k label --local -f - "$KIT_SELECTOR" -o yaml | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
  fi
  k -n "$NS_SQL" patch configmap "$STATE_CM" --type merge -p "$(jq -nc --arg k "$1" --arg v "$2" '{data: {($k): $v}}')" >/dev/null
}
state_get() { k -n "$NS_SQL" get configmap "$STATE_CM" -o json 2>/dev/null | jq -r --arg k "$1" '.data[$k] // empty'; }
state_del() {
  [ -n "$(state_get "$1")" ] || return 0
  k -n "$NS_SQL" patch configmap "$STATE_CM" --type json -p "$(jq -nc --arg k "$1" '[{op: "remove", path: ("/data/" + $k)}]')" >/dev/null
}
state_keys() { k -n "$NS_SQL" get configmap "$STATE_CM" -o json 2>/dev/null | jq -r --arg p "$1" '(.data // {}) | keys[] | select(startswith($p))'; }

# kit_cordon NODE: cordon only a node nobody else has cordoned, and record it. Returns 1 (and does
# nothing) when the node is already unschedulable: that cordon belongs to someone else.
kit_cordon() {
  [ "$(k get node "$1" -o jsonpath='{.spec.unschedulable}')" = true ] && return 1
  state_put "cordon.$1" "$(now)"
  k cordon "$1" >/dev/null
}
# kit_uncordon NODE: uncordon only what the kit recorded as its own cordon.
kit_uncordon() {
  [ -n "$(state_get "cordon.$1")" ] || return 0
  k uncordon "$1" >/dev/null
  state_del "cordon.$1"
}
