#!/usr/bin/env bash
# shellcheck shell=bash
# Refuses to run against anything that looks like production. Called by kit_init before any other
# command reaches the cluster. Every check fails closed: when it cannot decide, it refuses.

PREFLIGHT_TENANT_NS_MAX="${PREFLIGHT_TENANT_NS_MAX:-3}"

preflight_refuse() { printf 'PREFLIGHT REFUSED: %s\n' "$*" >&2; exit 90; }

preflight() {
  local ctx="$1" cluster server norm host deny="$KIT_DIR/deny-servers.sha256"
  [ -n "$ctx" ] || preflight_refuse "no --context given; the current context is never used"
  case "$(printf '%s' "$ctx" | tr '[:upper:]' '[:lower:]')" in
    *oms-prod*|*prod-us-east*) preflight_refuse "context '$ctx' names the production cluster" ;;
  esac
  # The server address comes from the kubeconfig entry of exactly this context (no cluster call).
  cluster=$(kubectl config view -o jsonpath="{.contexts[?(@.name==\"$ctx\")].context.cluster}" 2>/dev/null || true)
  [ -n "$cluster" ] || preflight_refuse "context '$ctx' is not in the kubeconfig"
  server=$(kubectl config view -o jsonpath="{.clusters[?(@.name==\"$cluster\")].cluster.server}" 2>/dev/null || true)
  [ -n "$server" ] || preflight_refuse "no server for cluster '$cluster'"
  norm=$(printf '%s' "$server" | tr '[:upper:]' '[:lower:]' | sed 's#/*$##')
  host=$(printf '%s' "$norm" | sed -E 's#^[a-z]+://##; s#:[0-9]+$##')
  [ -r "$deny" ] || preflight_refuse "deny list $deny is missing"
  local uh hh
  uh=$(printf '%s' "$norm" | sha256sum 2>/dev/null | awk '{print $1}' || true)
  [ -n "$uh" ] || uh=$(printf '%s' "$norm" | shasum -a 256 | awk '{print $1}')
  hh=$(printf '%s' "$host" | sha256sum 2>/dev/null | awk '{print $1}' || true)
  [ -n "$hh" ] || hh=$(printf '%s' "$host" | shasum -a 256 | awk '{print $1}')
  if grep -E -q "^(url $uh|host $hh)\$" "$deny"; then
    preflight_refuse "the API server of context '$ctx' is on the deny list ($deny)"
  fi
  # Live checks, read-only. A failure to read is a refusal.
  local nslist
  nslist=$(kubectl --context "$ctx" --request-timeout=20s get namespaces -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}') ||
    preflight_refuse "cannot list namespaces of '$ctx'"
  if printf '%s\n' "$nslist" | grep -qx 'sql-ag'; then
    preflight_refuse "namespace sql-ag exists (production SQL tier)"
  fi
  if printf '%s\n' "$nslist" | grep -qx 'sql-on-k8s-operator-system'; then
    preflight_refuse "namespace sql-on-k8s-operator-system exists (production operator)"
  fi
  # Any custom resource type of the production operator (v0.46, sql.mssql.microsoft.com) or of this
  # operator's group before the rename means: not a kit cluster.
  local crds old
  crds=$(kubectl --context "$ctx" --request-timeout=20s get crd -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}') ||
    preflight_refuse "cannot list CRDs of '$ctx'"
  for old in sql.mssql.microsoft.com "${OLD_API_GROUP:-sqlop.squiderp.net}"; do
    if printf '%s\n' "$crds" | grep -q "\.$(printf '%s' "$old" | sed 's/\./\\./g')\$"; then
      preflight_refuse "the cluster has resource types of the API group $old (the production operator's or the pre-rename group)"
    fi
  done
  local tenants
  tenants=$(printf '%s\n' "$nslist" | grep -c '^tenant-' || true)
  if [ "$tenants" -gt "$PREFLIGHT_TENANT_NS_MAX" ]; then
    preflight_refuse "$tenants namespaces named tenant-* (more than $PREFLIGHT_TENANT_NS_MAX): this looks like production"
  fi
  printf 'preflight ok: context %s (%s namespaces, %s tenant-*)\n' "$ctx" "$(printf '%s\n' "$nslist" | grep -c .)" "$tenants" >&2
}
