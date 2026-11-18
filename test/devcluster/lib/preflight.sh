#!/usr/bin/env bash
# shellcheck shell=bash
# Refuses to run against anything that looks like production. Called by kit_init before any other
# command reaches the cluster. Every check fails closed: when it cannot decide, it refuses.
# Nothing here is configurable from the environment.

PREFLIGHT_TENANT_NS_MAX=3
PREFLIGHT_NAME_PATTERN='oms-prod|prod-us-east'
# The positive marker the owner puts on a cluster the kit may use (one read-only check here):
#   kubectl --kubeconfig <dev-only file> --context <ctx> -n kube-public create configmap \
#     sqlop-devkit-allowed --from-literal=allowed=true
PREFLIGHT_MARKER_NS=kube-public
PREFLIGHT_MARKER_NAME=sqlop-devkit-allowed

preflight_refuse() { printf 'PREFLIGHT REFUSED: %s\n' "$*" >&2; exit 90; }

preflight_sha() { # sha256 of a string, GNU or BSD tools
  local h
  h=$(printf '%s' "$1" | sha256sum 2>/dev/null | awk '{print $1}' || true)
  [ -n "$h" ] || h=$(printf '%s' "$1" | shasum -a 256 | awk '{print $1}')
  printf '%s' "$h"
}

preflight() {
  local ctx="$1" kc="$KUBECONFIG_FILE" deny="$KIT_DIR/deny-servers.sha256"
  [ -n "$ctx" ] || preflight_refuse "no --context given; the current context is never used"
  [ -n "$kc" ] && [ -r "$kc" ] || preflight_refuse "no readable --kubeconfig given"
  [ -r "$deny" ] || preflight_refuse "deny list $deny is missing"
  local lc
  lc=$(printf '%s' "$ctx" | tr '[:upper:]' '[:lower:]')
  if printf '%s' "$lc" | grep -E -q "$PREFLIGHT_NAME_PATTERN"; then
    preflight_refuse "context '$ctx' names the production cluster"
  fi

  # The kubeconfig file itself (read offline): exactly one cluster, no production-looking names, no
  # server on the deny list. A kubeconfig that also knows production is refused outright.
  local clusters contexts nclusters cluster server norm host
  clusters=$(kubectl --kubeconfig "$kc" config view -o jsonpath='{range .clusters[*]}{.name}{"\t"}{.cluster.server}{"\n"}{end}' 2>/dev/null) ||
    preflight_refuse "cannot read kubeconfig $kc"
  contexts=$(kubectl --kubeconfig "$kc" config view -o jsonpath='{range .contexts[*]}{.name}{"\t"}{.context.cluster}{"\n"}{end}' 2>/dev/null) ||
    preflight_refuse "cannot read kubeconfig $kc"
  nclusters=$(printf '%s\n' "$clusters" | grep -c . || true)
  [ "$nclusters" = 1 ] || preflight_refuse "kubeconfig $kc holds $nclusters clusters; it must hold only the dev cluster"
  if printf '%s\n%s\n' "$clusters" "$contexts" | cut -f1 | tr '[:upper:]' '[:lower:]' | grep -E -q "$PREFLIGHT_NAME_PATTERN"; then
    preflight_refuse "kubeconfig $kc has a context or cluster with a production name"
  fi
  cluster=$(printf '%s\n' "$contexts" | awk -F'\t' -v c="$ctx" '$1 == c {print $2}')
  [ -n "$cluster" ] || preflight_refuse "context '$ctx' is not in $kc"
  server=$(printf '%s\n' "$clusters" | awk -F'\t' -v c="$cluster" '$1 == c {print $2}')
  [ -n "$server" ] || preflight_refuse "no server for cluster '$cluster'"
  norm=$(printf '%s' "$server" | tr '[:upper:]' '[:lower:]' | sed 's#/*$##')
  host=$(printf '%s' "$norm" | sed -E 's#^[a-z]+://##; s#:[0-9]+$##')
  if grep -E -q "^(url $(preflight_sha "$norm")|host $(preflight_sha "$host"))\$" "$deny"; then
    preflight_refuse "the API server of context '$ctx' is on the deny list ($deny)"
  fi

  # Live checks, read-only. A failure to read is a refusal.
  local kk=(kubectl --kubeconfig "$kc" --context "$ctx" --request-timeout=20s)
  local uid
  uid=$("${kk[@]}" get namespace kube-system -o jsonpath='{.metadata.uid}') || preflight_refuse "cannot read namespace kube-system of '$ctx'"
  if grep -q "^uid $(preflight_sha "$uid")\$" "$deny"; then
    preflight_refuse "the cluster's kube-system UID is on the deny list (the cluster itself, whatever its address)"
  fi
  local nslist
  nslist=$("${kk[@]}" get namespaces -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}') ||
    preflight_refuse "cannot list namespaces of '$ctx'"
  if printf '%s\n' "$nslist" | grep -qx 'sql-ag'; then
    preflight_refuse "namespace sql-ag exists (production SQL tier)"
  fi
  if printf '%s\n' "$nslist" | grep -qx 'sql-on-k8s-operator-system'; then
    preflight_refuse "namespace sql-on-k8s-operator-system exists (production operator)"
  fi
  local tenants
  tenants=$(printf '%s\n' "$nslist" | grep -c '^tenant-' || true)
  if [ "$tenants" -gt "$PREFLIGHT_TENANT_NS_MAX" ]; then
    preflight_refuse "$tenants namespaces named tenant-* (more than $PREFLIGHT_TENANT_NS_MAX): this looks like production"
  fi
  # A CRD of the production operator's group (v0.46, sql.mssql.microsoft.com) or of this operator's
  # pre-rename group refuses the cluster even when no object of it exists: the CRD names are checked,
  # not the objects.
  local crds old
  crds=$("${kk[@]}" get crd -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}') ||
    preflight_refuse "cannot list CRDs of '$ctx'"
  for old in sql.mssql.microsoft.com "${OLD_API_GROUP:-sqlop.squiderp.net}"; do
    if printf '%s\n' "$crds" | grep -q "\.$(printf '%s' "$old" | sed 's/\./\\./g')\$"; then
      preflight_refuse "the cluster has CRDs of the API group $old (the production operator's or the pre-rename group)"
    fi
  done
  # Positive marker: the owner marks a cluster as usable by the kit; production never carries it.
  local marker
  marker=$("${kk[@]}" -n "$PREFLIGHT_MARKER_NS" get configmap "$PREFLIGHT_MARKER_NAME" -o jsonpath='{.data.allowed}' 2>/dev/null || true)
  [ "$marker" = true ] || preflight_refuse "the cluster has no marker ConfigMap $PREFLIGHT_MARKER_NS/$PREFLIGHT_MARKER_NAME (allowed=true); the owner creates it once on a cluster the kit may use"

  KIT_PREFLIGHT_CONTEXT="$ctx"
  KIT_PREFLIGHT_SERVER="$norm"
  KIT_PREFLIGHT_KUBECONFIG="$kc"
  printf 'preflight ok: context %s (%s namespaces, %s tenant-*, marker present)\n' "$ctx" "$(printf '%s\n' "$nslist" | grep -c .)" "$tenants" >&2
}
