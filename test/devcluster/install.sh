#!/usr/bin/env bash
# Install the dev kit: operator, SQL tier, seeded databases, groups, load generators and watcher.
#
#   test/devcluster/install.sh --kubeconfig <dev-only file> --context <ctx> --operator-image <repo>@sha256:<digest> \
#       --kit-image <sqlkit image> [--variant base|existing-nodes|oms-dev|kind] [--seed-mb 300] \
#       [--sql-image <repo>@sha256:<digest>] [--ghcr-user USER --ghcr-token-file FILE] [--no-load]
#
# Never prunes, never deletes. Re-running is safe: secrets are created only when absent, applies are
# server-side, seeding is idempotent.
#
# Installs only what is missing (SQLOP-18):
#  - CRDs: one of this operator's CRDs that already exists and is not the kit's (no kit label, e.g. the
#    sqlop-system install on oms-dev) is left as it is and used; only absent CRDs are applied.
#  - Operator: when an operator of this repository already runs on the cluster (a Deployment outside the
#    kit, e.g. sqlop-system/mssql-operator-controller-manager), the kit installs NO operator of its own
#    (two leaders would act on the same objects) and uses that one: its namespace and Deployment are
#    written to the install record, the kit's RoleBindings name its ServiceAccount, and --operator-image
#    is optional (when given it must equal the running image). The kit never changes that Deployment, and a
#    failed Deployment listing refuses (never read as "no operator"). Tests that kill or fence the operator
#    (T08, T13) skip on such an install unless --allow-shared-operator-faults is given.
#  - Before any apply: an existing CRD must have every spec field of the kit's CRD; after phase 1 a server
#    dry run of the SQLInstanceSet must pass (CEL rules), before the operator, secrets or the set.
# hack/test-install.sh tests these checks offline.
set -euo pipefail
# shellcheck source=lib/common.sh
source "$(dirname "$0")/lib/common.sh"
# shellcheck source=lib/kitpods.sh
source "$KIT_DIR/lib/kitpods.sh"

VARIANT=base OPERATOR_IMAGE="" SQL_IMAGE="" SEED_MB=300 GHCR_USER="" GHCR_TOKEN_FILE="" SKIP_LOAD=0
kit_init "$@"
set -- "${KIT_ARGS[@]+"${KIT_ARGS[@]}"}"
while [ $# -gt 0 ]; do
  case "$1" in
    --variant) VARIANT="$2"; shift 2 ;;
    --operator-image) OPERATOR_IMAGE="$2"; shift 2 ;;
    --seed-mb) SEED_MB="$2"; shift 2 ;;
    --sql-image) SQL_IMAGE="$2"; shift 2 ;;
    --ghcr-user) GHCR_USER="$2"; shift 2 ;;
    --ghcr-token-file) GHCR_TOKEN_FILE="$2"; shift 2 ;;
    --no-load) SKIP_LOAD=1; shift ;;
    *) die "unknown option $1" ;;
  esac
done
# An operator of this repository that already runs, outside the kit, is used instead of installing one.
# The listing is read into a variable first: a failure inside a process substitution would go unnoticed
# under set -e and look like "no operator", and the kit would then install a second one (fail closed).
ops_raw=$(operator_deployments) || die "cannot list Deployments: refusing to decide whether an operator already runs"
ops=()
[ -z "$ops_raw" ] || mapfile -t ops <<<"$ops_raw"
existing=() own=()
for o in "${ops[@]+"${ops[@]}"}"; do
  case "$o" in */KIT=1) own+=("$o") ;; *) existing+=("$o") ;; esac
done
USE_EXISTING=0 EXISTING_SA=""
if [ "${#existing[@]}" -gt 1 ]; then
  die "more than one operator Deployment runs outside the kit (${existing[*]}): stop and ask; the kit installs nothing"
elif [ "${#existing[@]}" = 1 ]; then
  [ "${#own[@]}" = 0 ] || die "the kit's own operator (${own[*]}) runs next to ${existing[0]%/*/*}: two operators would act on the same objects; tear the kit down first"
  IFS=/ read -r NS_OP OP_DEPLOY EXISTING_SA _ <<<"${existing[0]}"
  USE_EXISTING=1
  running=$(k -n "$NS_OP" get deploy "$OP_DEPLOY" -o jsonpath='{.spec.template.spec.containers[?(@.name=="manager")].image}')
  [ -n "$running" ] || running=$(k -n "$NS_OP" get deploy "$OP_DEPLOY" -o jsonpath='{.spec.template.spec.containers[0].image}')
  if [ -n "$OPERATOR_IMAGE" ] && [ "$OPERATOR_IMAGE" != "$running" ]; then
    die "--operator-image $OPERATOR_IMAGE differs from the operator already running in $NS_OP ($running); the kit does not change that Deployment"
  fi
  OPERATOR_IMAGE=$running
  log "using the existing operator $NS_OP/$OP_DEPLOY (service account $EXISTING_SA, image $running); the kit installs no operator"
else
  [[ "$OPERATOR_IMAGE" =~ ^[^[:space:]@]+@sha256:[0-9a-f]{64}$ ]] || die "--operator-image must be <repo>@sha256:<digest>"
  [[ "$OPERATOR_IMAGE" != *@sha256:0000000000000000000000000000000000000000000000000000000000000000 ]] || die "--operator-image is the placeholder"
  NS_OP=$NS_OP_KIT OP_DEPLOY=mssql-operator-controller-manager
fi
require_kit_image
# The kit's pods mount the sa password: their image must be pinned by digest.
[[ "$KIT_IMAGE" =~ ^[^[:space:]@]+@sha256:[0-9a-f]{64}$ ]] || die "--kit-image must be <repo>@sha256:<digest> (its pods mount the sa password)"
RENDERED="$REPO_DIR/deploy/dev/rendered/$VARIANT.yaml"
[ -r "$RENDERED" ] || die "no rendered variant $RENDERED (make dev-render)"
OUT="$RESULTS_ROOT/../install"; mkdir -p "$OUT"
# Temporary files holding the sa password or the registry token are removed however the script ends.
trap 'rm -f "$OUT"/sa.?????? "$OUT"/ghcr.??????' EXIT
PLACEHOLDER='ghcr.io/dijarvrella/mssql-operator@sha256:0000000000000000000000000000000000000000000000000000000000000000'
sed "s#$PLACEHOLDER#$OPERATOR_IMAGE#" "$RENDERED" > "$OUT/manifest.yaml"
if [ "$USE_EXISTING" = 1 ]; then
  # Drop the kit's operator (its namespace, Deployment, ServiceAccount, metrics Service, leader-election
  # RBAC and cluster RBAC) and point the kit's remaining RoleBindings at the existing operator's account.
  yq -i "select(((.kind == \"Namespace\" and .metadata.name == \"$NS_OP_KIT\") or .metadata.namespace == \"$NS_OP_KIT\"
        or .kind == \"ClusterRole\" or .kind == \"ClusterRoleBinding\") | not)
    | (select(.kind == \"RoleBinding\") | .subjects[] | select(.kind == \"ServiceAccount\" and .namespace == \"$NS_OP_KIT\"))
        |= (.namespace = \"$NS_OP\" | .name = \"$EXISTING_SA\")" "$OUT/manifest.yaml"
  left=$(yq 'select(.metadata.namespace == "'"$NS_OP_KIT"'" or (.kind == "Namespace" and .metadata.name == "'"$NS_OP_KIT"'") or .kind == "Deployment") | .kind + "/" + .metadata.name' "$OUT/manifest.yaml")
  [ -z "$left" ] || die "the manifest still holds kit operator objects after removing them: $left"
  # A variant that changes the operator's flags (planned-moves*) has no effect on an existing operator:
  # its own flags decide. Said here so a test result is not read against the wrong flags.
  want=$(yq -o json 'select(.kind == "Deployment") | .spec.template.spec.containers[0].args' "$RENDERED" | jq -c . 2>/dev/null || true)
  have=$(k -n "$NS_OP" get deploy "$OP_DEPLOY" -o json | jq -c '.spec.template.spec.containers[0].args')
  [ "$want" = "$have" ] || log "NOTE: variant $VARIANT asks for operator args $want; the existing operator runs with $have and is not changed"
fi
if [ -n "$SQL_IMAGE" ]; then
  # another registry or image for SQL Server (a mirror, the private FTS image): still by digest
  [[ "$SQL_IMAGE" =~ ^[^[:space:]@]+@sha256:[0-9a-f]{64}$ ]] || die "--sql-image must be <repo>@sha256:<digest>"
  yq -i "(select(.kind == \"SQLInstanceSet\") | .spec.image) = \"$SQL_IMAGE\"" "$OUT/manifest.yaml"
fi

log "1/8 checks before the first apply (design 13.1)"
# The three CRDs of this operator (sets, groups, moves) may exist already (another install, or the kit's
# own earlier run); any OTHER CRD of the group is unknown to the kit and stops it.
other=$(k get crd -o name | grep -E "\.($(printf '%s' "$API_GROUP" | sed 's/\./\\./g')|$(printf '%s' "$OLD_API_GROUP" | sed 's/\./\\./g'))\$" |
  grep -v -E "/($CRD_SETS|$CRD_GROUPS|$CRD_MOVES)\$" || true)
[ -z "$other" ] || die "CRDs of this operator's groups that the kit does not install exist: $other (stop and ask, design 13.1)"
if k get crd -o name | grep -q "\.$(printf '%s' "$OLD_API_GROUP" | sed 's/\./\\./g')\$"; then
  die "CRDs of the old group $OLD_API_GROUP exist; remove that install first"
fi
if k get crd "$CRD_SETS" >/dev/null 2>&1; then
  n=$(k get sqlinstancesets."$API_GROUP" -A -o json | jq '[.items[] | select(.metadata.namespace != "'"$NS_SQL"'")] | length')
  [ "$n" = 0 ] || die "SQLInstanceSets exist outside $NS_SQL: another install uses this cluster"
fi
# Each member's nodeSelector (from the variant: the member label, or kubernetes.io/hostname on oms-dev)
# must select exactly one node, and the three members three different nodes.
member_nodes=""
for m in "${MEMBERS[@]}"; do
  sel=$(yq "select(.kind == \"SQLInstanceSet\") | .spec.members[] | select(.name == \"$m\") | .nodeSelector | to_entries | map(.key + \"=\" + .value) | join(\",\")" "$OUT/manifest.yaml")
  [ -n "$sel" ] || die "member $m has no nodeSelector in variant $VARIANT"
  nodes=$(k get nodes -l "$sel" -o name)
  c=$(printf '%s' "$nodes" | grep -c . || true)
  if [ "$c" != 1 ]; then
    if [ "$sel" = "$L_MEMBER=$m" ]; then
      die "need exactly one node labelled $L_MEMBER=$m (found $c): kubectl --kubeconfig $KUBECONFIG_FILE --context $CONTEXT label node <node> $L_MEMBER=$m"
    fi
    die "member $m: nodeSelector $sel selects $c nodes, need exactly one (a recreated node has a new name: update deploy/dev/$VARIANT)"
  fi
  case " $member_nodes " in *" $nodes "*) die "member $m: node $nodes is already used by another member" ;; esac
  member_nodes="$member_nodes $nodes"
done

# A CRD that exists without the kit label belongs to another install: it is used as it is, not applied
# (a server-side apply would make the kit a co-owner of its fields). It must serve v1alpha1, and its
# v1alpha1 schema must have every field the kit's own CRD has (an older CRD, e.g. one without the
# SQLOP-18 sizing fields, would refuse or prune the variant's objects): checked here, before any apply.
# schema_fields: the dotted paths of every property in a CRD's v1alpha1 schema (JSON on stdin).
schema_fields() {
  jq -r '.spec.versions[] | select(.name == "v1alpha1") | .schema.openAPIV3Schema
    | [paths | select(length >= 2 and .[-2] == "properties" and .[1] == "spec") | map(select(. != "properties" and . != "items")) | join(".")]
    | unique[]'
}
skip_crds=()
for crd in $(yq 'select(.kind == "CustomResourceDefinition") | .metadata.name' "$OUT/manifest.yaml"); do
  existing_json=$(k get crd "$crd" -o json 2>/dev/null) || continue
  [ "$(jq -r --arg kl "$KIT_LABEL_KEY" '.metadata.labels[$kl] // ""' <<<"$existing_json")" = "$KIT_LABEL_VAL" ] && continue
  jq -e '.spec.versions | any(.name == "v1alpha1" and .served == true)' >/dev/null <<<"$existing_json" ||
    die "CRD $crd exists (another install) but does not serve v1alpha1: stop and ask"
  kit_fields=$(yq -o json "select(.kind == \"CustomResourceDefinition\" and .metadata.name == \"$crd\")" "$OUT/manifest.yaml" | schema_fields) &&
    [ -n "$kit_fields" ] || die "cannot read the schema of the kit's CRD $crd"
  have_fields=$(schema_fields <<<"$existing_json") || die "cannot read the schema of the cluster's CRD $crd"
  missing=$(comm -23 <(sort -u <<<"$kit_fields") <(sort -u <<<"$have_fields") | head -20 | tr '\n' ' ')
  [ -z "$missing" ] || die "CRD $crd on the cluster (another install) lacks fields this kit's CRD has: $missing- it is older than the kit; upgrade that install's CRDs first (the kit does not change them)"
  log "CRD $crd exists (not the kit's): used as it is, not applied"
  skip_crds+=("$crd")
done

log "2/8 CRDs (only those missing, or the kit's own) and namespaces"
yq 'select(.kind == "CustomResourceDefinition" or .kind == "Namespace")' "$OUT/manifest.yaml" > "$OUT/phase1.yaml"
for crd in "${skip_crds[@]+"${skip_crds[@]}"}"; do
  yq -i "del(select(.kind == \"CustomResourceDefinition\" and .metadata.name == \"$crd\"))" "$OUT/phase1.yaml"
done
k apply --server-side --field-manager=sqlop-devkit -f "$OUT/phase1.yaml"
k wait --for=condition=Established --timeout=60s crd/"$CRD_SETS" crd/"$CRD_GROUPS" crd/"$CRD_MOVES"
# The CRDs the set will meet (another install's or the kit's) must accept it, CEL rules included (a schema
# check cannot see those): a server-side dry run, before the operator, the secrets or the set exist.
yq 'select(.kind == "SQLInstanceSet")' "$OUT/manifest.yaml" > "$OUT/set.yaml"
if ! dry=$(k apply --server-side --dry-run=server --field-manager=sqlop-devkit -f "$OUT/set.yaml" 2>&1); then
  die "the cluster's CRD refuses the variant's SQLInstanceSet ($VARIANT): $dry (variant oms-dev needs CRDs with the SQLOP-18 sizing contract)"
fi
k create namespace "$NS_CHAOS" --dry-run=client -o yaml |
  k label --local -f - "$KIT_SELECTOR" pod-security.kubernetes.io/enforce=privileged -o yaml |
  k apply --server-side --field-manager=sqlop-devkit -f -

log "3/8 secrets (created only when absent; values never printed)"
if ! k -n "$NS_SQL" get secret "$SA_SECRET" >/dev/null 2>&1; then
  pwfile=$(mktemp "$OUT/sa.XXXXXX"); chmod 600 "$pwfile"
  printf 'Aa1-%s' "$(openssl rand -hex 24)" > "$pwfile"
  for ns in "$NS_SQL" "$NS_LOAD"; do
    k -n "$ns" create secret generic "$SA_SECRET" --from-file=password="$pwfile" --dry-run=client -o yaml |
      k label --local -f - "$KIT_SELECTOR" -o yaml | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
  done
  rm -f "$pwfile"
fi
if [ -n "$GHCR_TOKEN_FILE" ]; then
  [ -n "$GHCR_USER" ] || die "--ghcr-token-file needs --ghcr-user"
  cfg=$(mktemp "$OUT/ghcr.XXXXXX"); chmod 600 "$cfg"
  jq -n --arg u "$GHCR_USER" --rawfile t "$GHCR_TOKEN_FILE" \
    '{auths: {"ghcr.io": {auth: ("\($u):\($t | rtrimstr("\n"))" | @base64)}}}' > "$cfg"
  pull_ns=("$NS_SQL" "$NS_LOAD" "$NS_TA" "$NS_TB" "$NS_OUT" "$NS_CHAOS")
  # the kit's own operator only; an existing operator's namespace is never written to
  [ "$USE_EXISTING" = 1 ] || pull_ns+=("$NS_OP_KIT")
  for ns in "${pull_ns[@]}"; do
    k -n "$ns" create secret generic sqlop-dev-ghcr --type=kubernetes.io/dockerconfigjson \
      --from-file=.dockerconfigjson="$cfg" --dry-run=client -o yaml |
      k label --local -f - "$KIT_SELECTOR" -o yaml | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
  done
  rm -f "$cfg"
fi

log "4/8 $([ "$USE_EXISTING" = 1 ] && echo "RBAC (existing operator $NS_OP)" || echo "operator, RBAC") and the SQLInstanceSet (groups come after seeding)"
yq 'select(.kind != "CustomResourceDefinition" and .kind != "Namespace" and .kind != "SQLDatabaseGroup")' "$OUT/manifest.yaml" > "$OUT/phase2.yaml"
yq 'select(.kind == "SQLDatabaseGroup")' "$OUT/manifest.yaml" > "$OUT/groups.yaml"
k apply --server-side --field-manager=sqlop-devkit -f "$OUT/phase2.yaml"
k -n "$NS_SQL" create configmap sqlop-devkit-install --from-literal=kitImage="$KIT_IMAGE" \
  --from-literal=operatorImage="$OPERATOR_IMAGE" --from-literal=variant="$VARIANT" --from-literal=installedAt="$(now)" \
  --from-literal=operatorNamespace="$NS_OP" --from-literal=operatorDeployment="$OP_DEPLOY" --from-literal=operatorExisting="$USE_EXISTING" \
  --dry-run=client -o yaml | k label --local -f - "$KIT_SELECTOR" -o yaml | k apply --server-side --force-conflicts --field-manager=sqlop-devkit -f - >/dev/null
k -n "$NS_OP" rollout status deploy/"$OP_DEPLOY" --timeout=300s

log "5/8 waiting for the instance set to become Ready (image pull of ~1.5 GB per node on the first run)"
start=$(epoch)
until [ "$(k -n "$NS_SQL" get sqlinstanceset "$SET" -o jsonpath='{.status.phase}' 2>/dev/null)" = Ready ]; do
  if [ $(( $(epoch) - start )) -gt "${SET_READY_TIMEOUT:-1500}" ]; then
    k -n "$NS_SQL" get sqlinstanceset "$SET" -o yaml > "$OUT/set-not-ready.yaml" 2>&1 || true
    k -n "$NS_SQL" get pods -o wide >&2 || true
    die "the instance set did not become Ready in ${SET_READY_TIMEOUT:-1500}s (status in $OUT/set-not-ready.yaml)"
  fi
  sleep 10
done
log "instance set Ready after $(( $(epoch) - start ))s"

log "6/8 seeding the databases on their preferred primaries (${SEED_MB} MB each)"
for m in "${MEMBERS[@]}"; do
  dbs=()
  for g in "${KIT_GROUPS[@]}"; do [ "${GROUP_PREFERRED[$g]}" = "$m" ] && dbs+=("${GROUP_DB[$g]}"); done
  [ "${#dbs[@]}" -gt 0 ] || continue
  k -n "$NS_SQL" delete job "kit-seed-$m" --ignore-not-found >/dev/null
  seed_job_yaml "$m" "$SEED_MB" "${dbs[@]}" | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
done
for m in "${MEMBERS[@]}"; do
  if ! k -n "$NS_SQL" wait --for=condition=Complete --timeout="${SEED_TIMEOUT:-1800}s" job/"kit-seed-$m"; then
    k -n "$NS_SQL" logs job/"kit-seed-$m" --tail=50 >&2 || true
    die "seeding on member $m did not complete"
  fi
  k -n "$NS_SQL" logs job/"kit-seed-$m" > "$OUT/seed-$m.log" 2>&1 || true
done

log "7/8 the SQLDatabaseGroups"
# Automatic rejoin stays off. Refused: any group whose spec.resync.automaticRejoin is not exactly the
# boolean false, and any container in the manifest whose args carry the rejoin flag in any form other
# than an explicit "=false" (the bare flag is true for a Go bool flag; =true, =1, =t, any case).
if [ "$(yq ea '[select(.kind == "SQLDatabaseGroup") | (.spec.resync.automaticRejoin | type) == "!!bool" and .spec.resync.automaticRejoin == false] | all' "$OUT/groups.yaml")" != true ]; then
  die "a kit group does not set spec.resync.automaticRejoin to the boolean false"
fi
bad_flags=$(yq ea '[.. | select(tag == "!!map") | select(has("args")) | .args[] | select(test("(?i)^-{1,2}allow-automatic-rejoin(=|$)")) | select(test("(?i)^-{1,2}allow-automatic-rejoin=false$") | not)] | join(" ")' "$OUT/manifest.yaml")
[ -z "$bad_flags" ] || die "the manifest switches on automatic rejoin ($bad_flags); no kit variant may"
k apply --server-side --field-manager=sqlop-devkit -f "$OUT/groups.yaml"
if secs=$(wait_converged "${CONVERGE_TIMEOUT:-1800}"); then
  log "all groups Healthy after ${secs}s"
else
  groups_json | jq . >&2 || true
  die "groups not Healthy after ${secs}s"
fi

if [ "$SKIP_LOAD" = 0 ]; then
  log "8/8 watcher and load generators"
  "$KIT_DIR/load.sh" --kubeconfig "$KUBECONFIG_FILE" --context "$CONTEXT" --kit-image "$KIT_IMAGE" start
fi
log "install done. Next: test/devcluster/run-tests.sh --kubeconfig $KUBECONFIG_FILE --context $CONTEXT"
