#!/usr/bin/env bash
# Offline test of lib/preflight.sh with a stubbed kubectl (no cluster, no real kubectl needed).
# Every case must end in "PREFLIGHT REFUSED" except "ok", which must pass. Run by make dev-kit-test.
set -euo pipefail
kit="$(cd "$(dirname "$0")/.." && pwd)"
work=$(mktemp -d "${TMPDIR:-/tmp}/preflight-test.XXXXXX")
# The uid case appends a test line to deny-servers.sha256 and restores it; the trap restores it too.
trap '[ -f "$work/deny.bak" ] && cp "$work/deny.bak" "$kit/deny-servers.sha256"; rm -f "$work"/* 2>/dev/null; rmdir "$work" 2>/dev/null || true' EXIT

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
cp "$kit/deny-servers.sha256" "$work/deny.bak"
printf 'uid %s\n' "$(printf '%s' "$uid_test" | { sha256sum 2>/dev/null || shasum -a 256; } | awk '{print $1}')" >> "$kit/deny-servers.sha256"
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
reset; out=$(bash -c 'source "$1/lib/common.sh"; kit_init --kubeconfig "$2" --context kubernetes-admin@oms-prod-us-east-va' _ "$kit" "$work/kc" 2>&1) || true
[[ "$out" == *"names the production cluster"* ]] && echo "ok   production context name" || { echo "FAIL production context name: $out"; failed=1; }
exit "$failed"
