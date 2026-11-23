#!/usr/bin/env bash
# Offline test of install.sh's checks before its first apply (SQLOP-18), with a stubbed kubectl: no
# cluster. Run by make dev-kit-test. Every case stops the install at its first real apply (the stub
# refuses it) or earlier, and checks what install.sh decided and what it would have applied:
#  - a failing Deployment listing refuses (fail closed: never "no operator found" by accident);
#  - an existing operator outside the kit is detected and used: the manifest keeps no Deployment, no
#    ClusterRole/ClusterRoleBinding and nothing in sqlop-dev-system, its RoleBindings name the existing
#    operator's ServiceAccount, and existing CRDs without the kit label are not applied;
#  - two operators outside the kit, the kit's own operator next to one, and an --operator-image that
#    differs from the running one all refuse;
#  - member nodeSelectors that match 0 or 2 nodes, or put two members on one node, refuse;
#  - an existing CRD that lacks spec fields the kit's CRD has refuses before any apply, and a server-side
#    dry run of the SQLInstanceSet that the cluster refuses stops the install before the operator or set.
set -euo pipefail
kit="$(cd "$(dirname "$0")/.." && pwd)"
repo="$(cd "$kit/../.." && pwd)"
work=$(mktemp -d "${TMPDIR:-/tmp}/install-test.XXXXXX")
trap 'rm -rf "$work"' EXIT
failed=0
ok() { echo "ok   $*"; }
bad() { echo "FAIL $*"; failed=1; }

N1=sql-ag-r3-16-node-87af57 N2=sql-ag-r3-16-node-e835dd N3=sql-ag-r3-16-node-49e2e3
G=sqlop.digitaldisruptors.tech
RUNNING='ghcr.io/squiderp/mssql-operator@sha256:7de4c90d00000000000000000000000000000000000000000000000000000000'
KITIMG='ghcr.io/dijarvrella/sqlkit@sha256:1111111111111111111111111111111111111111111111111111111111111111'
mkdir -p "$work/bin"
cat > "$work/bin/kubectl" <<'STUB'
#!/usr/bin/env bash
kc=""; args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do [ "${args[$i]}" = --kubeconfig ] && kc=${args[$((i + 1))]}; done
all=" $* "
d=$STUB_DIR
case "$all" in
  *" config view "*)
    case "$all" in
      *'.clusters[*]'*) yq '.clusters[] | .name + " " + .cluster.server' "$kc" | tr ' ' '\t' ;;
      *'.contexts[*]'*) yq '.contexts[] | .name + " " + .context.cluster' "$kc" | tr ' ' '\t' ;;
    esac ;;
  *" get namespace kube-system "*) printf 'dev-uid-install' ;;
  *" get namespaces "*) printf 'default\nkube-system\nsqlop-system\n' ;;
  *" get configmap sqlop-devkit-allowed "*) printf true ;;
  *" get configmap sqlop-devkit-install "*) exit 1 ;;
  *" get deploy -A "*) [ -n "${FAIL_DEPLOY:-}" ] && { echo "Unable to connect to the server: timeout" >&2; exit 1; }; cat "$d/deploys.json" ;;
  *" get deploy "*" -o json "*) printf '{"spec":{"template":{"spec":{"containers":[{"name":"manager","args":["--leader-elect"]}]}}}}' ;;
  *" get deploy "*) printf '%s' "$RUNNING_IMAGE" ;;
  *" get crd -o jsonpath"*|*" get crd -o name "*)
    for f in "$d"/crd-*.json; do [ -e "$f" ] || continue; n=${f##*/crd-}; n=${n%.json}
      case "$all" in *jsonpath*) echo "$n" ;; *) echo "customresourcedefinition.apiextensions.k8s.io/$n" ;; esac; done ;;
  *" get crd "*" -o json "*) n=$(sed -E 's/.* get crd ([^ ]+) .*/\1/' <<<"$all"); [ -f "$d/crd-$n.json" ] && cat "$d/crd-$n.json" || exit 1 ;;
  *" get crd "*) n=$(sed -E 's/.* get crd ([^ ]+) .*/\1/' <<<"$all"); [ -f "$d/crd-$n.json" ] || exit 1 ;;
  *" get sqlinstancesets."*) printf '{"items":[]}' ;;
  *" get nodes -l "*)
    sel=$(sed -E 's/.* -l ([^ ]+) .*/\1/' <<<"$all"); host=${sel#kubernetes.io/hostname=}
    case "${NODES_MODE:-ok}:$host" in
      zero:*87af57) ;;
      two:*87af57) printf 'node/%s\nnode/%s-x\n' "$host" "$host" ;;
      same:*e835dd) printf 'node/sql-ag-r3-16-node-87af57\n' ;;
      *) printf 'node/%s\n' "$host" ;;
    esac ;;
  *" apply "*"--dry-run=server"*)
    [ -n "${DRY_FAIL:-}" ] && { echo 'SQLInstanceSet.sqlop.digitaldisruptors.tech "dev" is invalid: spec.memory: Invalid value: maxServerMemoryMB must be <= memoryLimitMB - 8192' >&2; exit 1; }
    echo DRYRUN >> "$d/calls" ;;
  *" apply "*)
    f=$(sed -E 's/.* -f ([^ ]+) .*/\1/' <<<"$all"); echo "APPLY $f" >> "$d/calls"
    case "$f" in */phase1.yaml) cp "$f" "$d/phase1.copy"; [ -n "${CONTINUE_PHASE1:-}" ] && exit 0 ;; esac
    echo "stub: apply refused (end of the test)" >&2; exit 7 ;;
  *" wait "*) ;;
  *" create namespace "*) printf 'apiVersion: v1\nkind: Namespace\nmetadata: {name: x}\n' ;;
  *" label "*"--local"*) cat ;;
  *) echo "stub: unexpected call: $*" >&2; exit 2 ;;
esac
STUB
chmod +x "$work/bin/kubectl"
printf 'apiVersion: v1\nkind: Config\nclusters:\n- {name: c1, cluster: {server: "https://127.0.0.1:6443"}}\ncontexts:\n- {name: dev, context: {cluster: c1, user: u}}\nusers:\n- {name: u, user: {}}\n' > "$work/kc"
export STUB_DIR="$work" RUNNING_IMAGE="$RUNNING"

# deploys NAME...: the Deployment listing; each NAME is ns/name/sa[/kit]
deploys() {
  local items="" e ns name sa kitl
  for e in "$@"; do
    IFS=/ read -r ns name sa kitl <<<"$e"
    items+="${items:+,}{\"metadata\":{\"namespace\":\"$ns\",\"name\":\"$name\",\"labels\":{\"app.kubernetes.io/name\":\"mssql-operator\"$([ "$kitl" != kit ] || printf ',"app.kubernetes.io/part-of":"sqlop-devkit"')}},\"spec\":{\"template\":{\"spec\":{\"serviceAccountName\":\"$sa\",\"containers\":[{\"name\":\"manager\",\"image\":\"$RUNNING\"}]}}}}"
  done
  printf '{"items":[%s]}' "$items" > "$work/deploys.json"
}
# crds_existing [DROP_FIELD]: the three CRDs exist on the cluster WITHOUT the kit label (another install),
# from the rendered variant; DROP_FIELD removes one spec property of the sets CRD (an older CRD).
crds_existing() {
  local c
  for c in sqlinstancesets sqldatabasegroups sqldatabasemoves; do
    yq -o json "select(.kind == \"CustomResourceDefinition\" and .metadata.name == \"$c.$G\") | del(.metadata.labels)" \
      "$repo/deploy/dev/rendered/oms-dev.yaml" > "$work/crd-$c.$G.json"
  done
  if [ -n "${1:-}" ]; then
    jq --arg f "$1" '(.spec.versions[] | select(.name == "v1alpha1") | .schema.openAPIV3Schema.properties.spec.properties) |= del(.[$f])' \
      "$work/crd-sqlinstancesets.$G.json" > "$work/c.json" && mv "$work/c.json" "$work/crd-sqlinstancesets.$G.json"
  fi
}
reset() { rm -f "$work"/crd-*.json "$work/calls" "$work/phase1.copy"; rm -rf "$work/res" "$work/install"; : > "$work/calls"; deploys; }
run() { # run [install args]: output; exit code in $rc
  out=$(PATH="$work/bin:$PATH" bash "$kit/install.sh" --kubeconfig "$work/kc" --context dev --results "$work/res" \
    --kit-image "$KITIMG" --variant oms-dev "$@" 2>&1) && rc=0 || rc=$?
}
applies() { grep -c '^APPLY' "$work/calls" || true; }
expect_refused() { # expect_refused NAME PART [install args]: non-zero, PART in the output, nothing applied
  local name="$1" part="$2"; shift 2
  run "$@"
  if [ "$rc" != 0 ] && [[ "$out" == *"$part"* ]] && [ "$(applies)" = 0 ] && ! grep -q DRYRUN "$work/calls"; then ok "$name"
  else bad "$name (rc $rc, applies $(applies), want '$part'): $out"; fi
}

# ---- the operator ---------------------------------------------------------------------------------
reset; deploys sqlop-system/mssql-operator-controller-manager/sqlop-sa; export FAIL_DEPLOY=1
expect_refused "a failing Deployment listing refuses before any apply" "cannot list Deployments"
unset FAIL_DEPLOY

reset; deploys sqlop-system/mssql-operator-controller-manager/sqlop-sa; crds_existing
run
m="$work/install/manifest.yaml"
if [[ "$out" == *"using the existing operator sqlop-system/mssql-operator-controller-manager (service account sqlop-sa"* ]] &&
   [ "$rc" != 0 ] && [ "$(applies)" = 1 ] && grep -q '^APPLY .*/phase1.yaml' "$work/calls" &&
   [[ "$out" == *"CRD sqlinstancesets.$G exists (not the kit's): used as it is, not applied"* ]]; then
  ok "existing operator detected and used; stops at the first apply (stub)"
else bad "existing operator (rc $rc, applies $(applies)): $out"; fi
left=$(yq 'select(.kind == "Deployment" or .kind == "ClusterRole" or .kind == "ClusterRoleBinding" or .metadata.namespace == "sqlop-dev-system" or (.kind == "Namespace" and .metadata.name == "sqlop-dev-system")) | .kind + "/" + .metadata.name' "$m")
# (mssql-operator-move-source names the move SOURCE's operator, sqlop-system's, by design: not retargeted)
subj=$(yq -N 'select(.kind == "RoleBinding" and .metadata.name != "mssql-operator-move-source") | .subjects[] | select(.kind == "ServiceAccount") | .namespace + "/" + .name' "$m" | sort -u | tr '\n' ' ')
nrb=$(yq -N 'select(.kind == "RoleBinding" and .metadata.name != "mssql-operator-move-source") | .metadata.name' "$m" | grep -c . || true)
if [ -z "$left" ] && [ "$nrb" -ge 3 ] && [ "$subj" = "sqlop-system/sqlop-sa " ]; then
  ok "transformed manifest: no Deployment, cluster RBAC or sqlop-dev-system objects; $nrb RoleBindings name sqlop-system/sqlop-sa"
else bad "transformed manifest: left '$left', RoleBinding subjects '$subj' ($nrb)"; fi
if [ "$(yq 'select(.kind == "CustomResourceDefinition") | .metadata.name' "$work/phase1.copy" | grep -c . || true)" = 0 ] &&
   [ "$(yq 'select(.kind == "Namespace") | .metadata.name' "$work/phase1.copy" | grep -c . || true)" -ge 1 ]; then
  ok "existing CRDs without the kit label are not applied (phase 1 holds only namespaces)"
else bad "phase 1 still applies CRDs: $(yq '.kind + "/" + .metadata.name' "$work/phase1.copy" | tr '\n' ' ')"; fi

reset; deploys sqlop-system/mssql-operator-controller-manager/sqlop-sa other/mssql-operator/sa2; crds_existing
expect_refused "two operators outside the kit refuse" "more than one operator Deployment runs outside the kit"

reset; deploys sqlop-system/mssql-operator-controller-manager/sqlop-sa sqlop-dev-system/mssql-operator-controller-manager/mssql-operator-controller-manager/kit; crds_existing
expect_refused "the kit's own operator next to an existing one refuses" "two operators would act on the same objects"

reset; deploys sqlop-system/mssql-operator-controller-manager/sqlop-sa; crds_existing
expect_refused "an --operator-image that differs from the running one refuses" "differs from the operator already running" \
  --operator-image 'ghcr.io/dijarvrella/mssql-operator@sha256:2222222222222222222222222222222222222222222222222222222222222222'

reset; deploys
expect_refused "no operator anywhere: --operator-image by digest is required" "--operator-image must be <repo>@sha256:<digest>"

# ---- member nodes ---------------------------------------------------------------------------------
reset; deploys sqlop-system/mssql-operator-controller-manager/sqlop-sa; crds_existing
NODES_MODE=zero expect_refused "a member nodeSelector matching 0 nodes refuses" "member a: nodeSelector kubernetes.io/hostname=$N1 selects 0 nodes"
NODES_MODE=two expect_refused "a member nodeSelector matching 2 nodes refuses" "selects 2 nodes"
NODES_MODE=same expect_refused "two members on one node refuse" "member b: node node/$N1 is already used by another member"

# ---- CRDs of another install ----------------------------------------------------------------------
reset; deploys sqlop-system/mssql-operator-controller-manager/sqlop-sa; crds_existing members
expect_refused "an existing CRD lacking spec fields of the kit's CRD refuses before any apply" "lacks fields this kit's CRD has: spec.members"

reset; deploys sqlop-system/mssql-operator-controller-manager/sqlop-sa; crds_existing
CONTINUE_PHASE1=1 DRY_FAIL=1 run
if [ "$rc" != 0 ] && [[ "$out" == *"the cluster's CRD refuses the variant's SQLInstanceSet (oms-dev)"* ]] && [ "$(applies)" = 1 ] &&
   grep -q '^APPLY .*/phase1.yaml' "$work/calls"; then
  ok "a SQLInstanceSet the cluster's CRD refuses (server dry run) stops the install after phase 1, before operator/set"
else bad "dry run refused (rc $rc, applies $(applies)): $out"; fi

reset; deploys sqlop-system/mssql-operator-controller-manager/sqlop-sa; crds_existing
CONTINUE_PHASE1=1 run
if grep -q DRYRUN "$work/calls" && [[ "$out" != *"refuses the variant"* ]] && [ "$(applies)" = 2 ]; then
  ok "an accepted server dry run lets the install go on"
else bad "dry run accepted (rc $rc, calls $(tr '\n' ' ' < "$work/calls")): $out"; fi

# for the record: the planned dev size and nodes of the oms-dev variant
want="$N1 $N2 $N3"
got=$(yq 'select(.kind == "SQLInstanceSet") | .spec.members[].nodeSelector["kubernetes.io/hostname"]' "$repo/deploy/dev/rendered/oms-dev.yaml" | tr '\n' ' ')
[ "$got" = "$want " ] && ok "oms-dev variant pins a/b/c to the three existing sql-ag nodes" || bad "oms-dev nodes: $got"
exit "$failed"
