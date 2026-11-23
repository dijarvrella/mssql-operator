#!/usr/bin/env bash
# Offline test of lib/preflight.sh with a stubbed kubectl (no cluster, no real kubectl needed).
# Every case must end in "PREFLIGHT REFUSED" except "ok", which must pass. Run by make dev-kit-test.
set -euo pipefail
kit="$(cd "$(dirname "$0")/.." && pwd)"
work=$(mktemp -d "${TMPDIR:-/tmp}/preflight-test.XXXXXX")
# The uid cases append test lines to deny-servers.sha256 and dev-clusters.sha256 and restore them; the
# trap restores them too.
cp "$kit/deny-servers.sha256" "$work/deny.bak"; cp "$kit/dev-clusters.sha256" "$work/dev.bak"
trap 'cp "$work/deny.bak" "$kit/deny-servers.sha256"; cp "$work/dev.bak" "$kit/dev-clusters.sha256"; rm -f "$work"/* 2>/dev/null; rmdir "$work" 2>/dev/null || true' EXIT
sha() { printf '%s' "$1" | { sha256sum 2>/dev/null || shasum -a 256; } | awk '{print $1}'; }

# The stub answers the calls the preflight makes. Its behaviour comes from files in $work.
cat > "$work/kubectl" <<'STUB'
#!/usr/bin/env bash
kc=""; args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do [ "${args[$i]}" = --kubeconfig ] && kc=${args[$((i + 1))]}; done
all=" $* "
case "$all" in
  *" config view "*)
    case "$all" in
      # tab-separated like the jsonpath; built with tr because yq versions differ on "\t"
      *'.clusters[*]'*) yq '.clusters[] | .name + " " + .cluster.server' "$kc" | tr ' ' '\t' ;;
      *'.contexts[*]'*) yq '.contexts[] | .name + " " + .context.cluster' "$kc" | tr ' ' '\t' ;;
    esac ;;
  *" get namespace kube-system "*) cat "$STUB_DIR/uid" ;;
  *" get namespaces "*) cat "$STUB_DIR/namespaces" ;;
  *" get crd "*) cat "$STUB_DIR/crds" 2>/dev/null || true ;;
  *" get configmap sqlop-devkit-allowed "*) cat "$STUB_DIR/marker" 2>/dev/null || exit 1 ;;
  *) echo "stub: unexpected call: $*" >&2; exit 2 ;;
esac
STUB
chmod +x "$work/kubectl"
export STUB_DIR="$work" PATH="$work:$PATH"

kubeconfig() { # kubeconfig FILE SERVER [EXTRA_CONTEXT_NAME]
  { printf 'apiVersion: v1\nkind: Config\nclusters:\n- {name: c1, cluster: {server: "%s"}}\ncontexts:\n- {name: dev, context: {cluster: c1, user: u}}\n' "$2"
    [ -n "${3:-}" ] && printf -- '- {name: %s, context: {cluster: c1, user: u}}\n' "$3"
    printf 'users:\n- {name: u, user: {}}\n'; } > "$1"
}
reset() { printf 'dev-uid-0001' > "$work/uid"; printf 'default\nkube-system\n' > "$work/namespaces"; : > "$work/crds"; printf 'true' > "$work/marker"; }
run() { # run NAME EXPECT(refuse|pass) EXPECTED_MESSAGE_PART [KUBECONFIG]
  local out rc=0
  out=$(bash -c 'source "$1/lib/common.sh"; kit_init --kubeconfig "$2" --context dev' _ "$kit" "${4:-$work/kc}" 2>&1) || rc=$?
  if [ "$2" = refuse ] && [ "$rc" = 90 ] && [[ "$out" == *"PREFLIGHT REFUSED"*"$3"* ]]; then echo "ok   $1: $(tail -1 <<<"$out" | cut -c1-110)";
  elif [ "$2" = pass ] && [ "$rc" = 0 ]; then echo "ok   $1: passed";
  else echo "FAIL $1 (rc $rc, expected '$3'): $out"; failed=1; fi
}
failed=0
kubeconfig "$work/kc" "https://127.0.0.1:6443"

reset; run "ok (dev cluster, marker present)" pass ""
reset; printf 'something-else' > "$work/uid"; run "kube-system UID not listed passes" pass ""
# the production cluster's kube-system UID hash is in deny-servers.sha256; the stub cannot know the
# UID itself, so the uid branch is exercised with a deny-list entry for a test UID:
reset; uid_test="uid-under-test-$$"; printf '%s' "$uid_test" > "$work/uid"
printf 'uid %s\n' "$(sha "$uid_test")" >> "$kit/deny-servers.sha256"
run "kube-system UID on the deny list" refuse "kube-system UID is on the deny list"
cp "$work/deny.bak" "$kit/deny-servers.sha256"
grep -q '^uid 52f79853e6f8e055c07b80026f6a2099692b0a3faa1c5b44307f04eb95ec1cd1$' "$kit/deny-servers.sha256" &&
  echo "ok   production kube-system UID entry present" || { echo "FAIL production uid entry missing"; failed=1; }
reset; rm "$work/marker"; run "no marker ConfigMap" refuse "no marker ConfigMap"
reset; printf 'default\nsql-ag\n' > "$work/namespaces"; run "namespace sql-ag" refuse "namespace sql-ag exists"
reset; printf 'default\ntenant-a\ntenant-b\ntenant-c\ntenant-d\n' > "$work/namespaces"; run "four tenant-* namespaces" refuse "namespaces named tenant-*"
reset; printf 'sqlserverinstances.sql.mssql.microsoft''.com\n' > "$work/crds"; run "CRD of the production operator group" refuse "has CRDs of the API group"
reset; kubeconfig "$work/kc2" "https://127.0.0.1:6443" "kubernetes-admin@oms-prod-x"; run "production-named context in the file" refuse "production name" "$work/kc2"
reset; { printf 'apiVersion: v1\nkind: Config\nclusters:\n- {name: c1, cluster: {server: "https://a:1"}}\n- {name: c2, cluster: {server: "https://b:1"}}\n'
  printf 'contexts:\n- {name: dev, context: {cluster: c1, user: u}}\nusers:\n- {name: u, user: {}}\n'; } > "$work/kc3"; run "two clusters in the file" refuse "holds 2 clusters" "$work/kc3"
# ---- dev-clusters.sha256 (SQLOP-18): a listed dev cluster may hold the old SQL tier --------------------
oldtier() { printf 'default\nkube-system\nsql-ag\nsql-on-k8s-operator-system\ntenant-upstateproduce-test\n' > "$work/namespaces"
  printf 'sqlserverinstances.sql.mssql.microsoft''.com\nsqlserveravailabilitygroups.sql.mssql.microsoft''.com\nsqldatabasemoves.sqlop.digitaldisruptors.tech\n' > "$work/crds"; }
dev_uid="dev-uid-listed-$$"
printf 'uid %s c1\n' "$(sha "$dev_uid")" >> "$kit/dev-clusters.sha256"
reset; printf '%s' "$dev_uid" > "$work/uid"; oldtier; run "listed dev cluster beside the old tier" pass ""
out=$(bash -c 'source "$1/lib/common.sh"; kit_init --kubeconfig "$2" --context dev' _ "$kit" "$work/kc" 2>&1) || true
[[ "$out" == *"listed dev cluster c1; coexisting with the old tier: sql-ag sql-on-k8s-operator-system CRDs:"* ]] &&
  echo "ok   listed dev cluster: the coexistence is reported" || { echo "FAIL coexistence report: $out"; failed=1; }
reset; printf '%s' "$dev_uid" > "$work/uid"; oldtier; rm "$work/marker"; run "listed dev cluster without the marker" refuse "no marker ConfigMap"
reset; printf '%s' "$dev_uid" > "$work/uid"; oldtier; printf 'false' > "$work/marker"; run "listed dev cluster, marker allowed=false" refuse "no marker ConfigMap"
reset; printf '%s' "$dev_uid" > "$work/uid"; oldtier; printf 'default\nsql-ag\ntenant-a\ntenant-b\ntenant-c\ntenant-d\n' > "$work/namespaces"
run "listed dev cluster with four tenant-* namespaces" refuse "namespaces named tenant-*"
reset; printf '%s' "$dev_uid" > "$work/uid"; oldtier; printf 'x.sqlop.squiderp''.net\n' >> "$work/crds"; run "listed dev cluster with the pre-rename group" refuse "(the pre-rename group)"
reset; printf 'dev-uid-other' > "$work/uid"; oldtier; run "unlisted cluster beside the old tier" refuse "not a listed dev cluster"
# the UID is listed, but for another cluster name than the context's
reset; uid_named="dev-uid-named-$$"; printf '%s' "$uid_named" > "$work/uid"; printf 'uid %s other-cluster\n' "$(sha "$uid_named")" >> "$kit/dev-clusters.sha256"
oldtier; run "listed UID under another cluster name" refuse "for cluster 'other-cluster'"
# a UID on BOTH lists: the deny list wins, for that cluster and for every other
reset; uid_both="uid-both-$$"; printf '%s' "$uid_both" > "$work/uid"
printf 'uid %s\n' "$(sha "$uid_both")" >> "$kit/deny-servers.sha256"; printf 'uid %s c1\n' "$(sha "$uid_both")" >> "$kit/dev-clusters.sha256"
run "UID on the deny list and the dev list" refuse "kube-system UID is on the deny list"
reset; printf '%s' "$dev_uid" > "$work/uid"; oldtier; run "a dev list that repeats a denied UID refuses every cluster" refuse "lists a kube-system UID that is on the deny list"
cp "$work/deny.bak" "$kit/deny-servers.sha256"
# the production UID hash on the dev list refuses every run (the real deny list is used here)
printf 'uid 52f79853e6f8e055c07b80026f6a2099692b0a3faa1c5b44307f04eb95ec1cd1 c1\n' >> "$kit/dev-clusters.sha256"
reset; printf '%s' "$dev_uid" > "$work/uid"; run "production UID copied into the dev list" refuse "lists a kube-system UID that is on the deny list"
cp "$work/dev.bak" "$kit/dev-clusters.sha256"
# the checked-in dev list: oms-dev-us-east-va only, and nothing from the deny list
grep -q '^uid 13d5373bb48ef96c935f9aacf707f0f13595ff036f62c65d7acccb982cc59ed9 oms-dev-us-east-va$' "$kit/dev-clusters.sha256" &&
  echo "ok   dev list holds oms-dev-us-east-va" || { echo "FAIL dev list entry for oms-dev-us-east-va missing"; failed=1; }
if awk 'NR == FNR { if ($1 == "uid") d[$2] = 1; next } $1 == "uid" && ($2 in d) {f = 1} END {exit !f}' "$kit/deny-servers.sha256" "$kit/dev-clusters.sha256"; then
  echo "FAIL the checked-in dev list repeats a denied UID"; failed=1
else echo "ok   the checked-in dev list repeats no denied UID"; fi
[ "$(grep -c '^uid ' "$kit/dev-clusters.sha256")" = 1 ] && echo "ok   the checked-in dev list has one entry" || { echo "FAIL the dev list has more than one entry"; failed=1; }

reset; out=$(bash -c 'source "$1/lib/common.sh"; kit_init --kubeconfig "$2" --context kubernetes-admin@oms-prod-us-east-va' _ "$kit" "$work/kc" 2>&1) || true
[[ "$out" == *"names the production cluster"* ]] && echo "ok   production context name" || { echo "FAIL production context name: $out"; failed=1; }
exit "$failed"
