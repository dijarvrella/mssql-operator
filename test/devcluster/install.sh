#!/usr/bin/env bash
# Install the dev kit: operator, SQL tier, seeded databases, groups, load generators and watcher.
#
#   test/devcluster/install.sh --kubeconfig <dev-only file> --context <ctx> --operator-image <repo>@sha256:<digest> \
#       --kit-image <sqlkit image> [--variant base|existing-nodes|kind] [--seed-mb 300] \
#       [--sql-image <repo>@sha256:<digest>] [--ghcr-user USER --ghcr-token-file FILE] [--no-load]
#
# Never prunes, never deletes. Re-running is safe: secrets are created only when absent, applies are
# server-side, seeding is idempotent.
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
[[ "$OPERATOR_IMAGE" =~ ^[^[:space:]@]+@sha256:[0-9a-f]{64}$ ]] || die "--operator-image must be <repo>@sha256:<digest>"
[[ "$OPERATOR_IMAGE" != *@sha256:0000000000000000000000000000000000000000000000000000000000000000 ]] || die "--operator-image is the placeholder"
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
if [ -n "$SQL_IMAGE" ]; then
  # another registry or image for SQL Server (a mirror, the private FTS image): still by digest
  [[ "$SQL_IMAGE" =~ ^[^[:space:]@]+@sha256:[0-9a-f]{64}$ ]] || die "--sql-image must be <repo>@sha256:<digest>"
  yq -i "(select(.kind == \"SQLInstanceSet\") | .spec.image) = \"$SQL_IMAGE\"" "$OUT/manifest.yaml"
fi

log "1/8 checks before the first apply (design 13.1)"
other=$(k get crd -o name | grep -E "\.($(printf '%s' "$API_GROUP" | sed 's/\./\\./g')|$(printf '%s' "$OLD_API_GROUP" | sed 's/\./\\./g'))\$" |
  grep -v -E "/($CRD_SETS|$CRD_GROUPS)\$" || true)
[ -z "$other" ] || die "CRDs of this operator's groups that the kit does not install exist: $other (stop and ask, design 13.1)"
if k get crd -o name | grep -q "\.$(printf '%s' "$OLD_API_GROUP" | sed 's/\./\\./g')\$"; then
  die "CRDs of the old group $OLD_API_GROUP exist; remove that install first"
fi
if k get crd "$CRD_SETS" >/dev/null 2>&1; then
  n=$(k get sqlinstancesets."$API_GROUP" -A -o json | jq '[.items[] | select(.metadata.namespace != "'"$NS_SQL"'")] | length')
  [ "$n" = 0 ] || die "SQLInstanceSets exist outside $NS_SQL: another install uses this cluster"
fi
for m in "${MEMBERS[@]}"; do
  c=$(k get nodes -l "$L_MEMBER=$m" -o name | wc -l | tr -d ' ')
  [ "$c" = 1 ] || die "need exactly one node labelled $L_MEMBER=$m (found $c): kubectl --kubeconfig $KUBECONFIG_FILE --context $CONTEXT label node <node> $L_MEMBER=$m"
done

log "2/8 CRDs and namespaces"
yq 'select(.kind == "CustomResourceDefinition" or .kind == "Namespace")' "$OUT/manifest.yaml" > "$OUT/phase1.yaml"
k apply --server-side --field-manager=sqlop-devkit -f "$OUT/phase1.yaml"
k wait --for=condition=Established --timeout=60s crd/"$CRD_SETS" crd/"$CRD_GROUPS"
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
  for ns in "$NS_OP" "$NS_SQL" "$NS_LOAD" "$NS_TA" "$NS_TB" "$NS_OUT" "$NS_CHAOS"; do
    k -n "$ns" create secret generic sqlop-dev-ghcr --type=kubernetes.io/dockerconfigjson \
      --from-file=.dockerconfigjson="$cfg" --dry-run=client -o yaml |
      k label --local -f - "$KIT_SELECTOR" -o yaml | k apply --server-side --field-manager=sqlop-devkit -f - >/dev/null
  done
  rm -f "$cfg"
fi

log "4/8 operator, RBAC and the SQLInstanceSet (groups come after seeding)"
yq 'select(.kind != "CustomResourceDefinition" and .kind != "Namespace" and .kind != "SQLDatabaseGroup")' "$OUT/manifest.yaml" > "$OUT/phase2.yaml"
yq 'select(.kind == "SQLDatabaseGroup")' "$OUT/manifest.yaml" > "$OUT/groups.yaml"
k apply --server-side --field-manager=sqlop-devkit -f "$OUT/phase2.yaml"
k -n "$NS_SQL" create configmap sqlop-devkit-install --from-literal=kitImage="$KIT_IMAGE" \
  --from-literal=operatorImage="$OPERATOR_IMAGE" --from-literal=variant="$VARIANT" --from-literal=installedAt="$(now)" \
  --dry-run=client -o yaml | k label --local -f - "$KIT_SELECTOR" -o yaml | k apply --server-side --force-conflicts --field-manager=sqlop-devkit -f - >/dev/null
k -n "$NS_OP" rollout status deploy/mssql-operator-controller-manager --timeout=300s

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
