#!/usr/bin/env bash
# shellcheck shell=bash
# Refuses to run against anything that looks like production. Called by kit_init before any other
# command reaches the cluster. Every check fails closed: when it cannot decide, it refuses.
# Nothing here is configurable from the environment.
#
# The old SQL tier (namespaces sql-ag and sql-on-k8s-operator-system, CRDs of the old operator's group)
# is a sign of production and refuses the cluster, EXCEPT on a dev cluster listed in dev-clusters.sha256
# by the SHA-256 of its kube-system UID together with its kubeconfig cluster name (SQLOP-18: the
# rehearsal moves databases off dev's old tier, so the kit must run beside it). On a listed cluster
# every other check still applies: context and kubeconfig names, the deny list (the production
# kube-system UID is refused before the dev list is read, and a dev list that repeats a denied UID
# refuses every run), the tenant-* count, the pre-rename CRD group, and the owner's marker ConfigMap.

PREFLIGHT_TENANT_NS_MAX=3
PREFLIGHT_NAME_PATTERN='oms-prod|prod-us-east'
# The positive marker the owner puts on a cluster the kit may use (one read-only check here):
#   kubectl --kubeconfig <dev-only file> --context <ctx> -n kube-public create configmap \
#     sqlop-devkit-allowed --from-literal=allowed=true
PREFLIGHT_MARKER_NS=kube-public
PREFLIGHT_MARKER_NAME=sqlop-devkit-allowed
# Dev clusters allowed to hold the old SQL tier next to the kit (SQLOP-18): dev-clusters.sha256, matched
# by the SHA-256 of the kube-system UID AND the kubeconfig cluster name. See that file.
PREFLIGHT_OLD_TIER_NAMESPACES='sql-ag sql-on-k8s-operator-system'

preflight_refuse() { printf 'PREFLIGHT REFUSED: %s\n' "$*" >&2; exit 90; }

preflight_sha() { # sha256 of a string, GNU or BSD tools
  local h
  h=$(printf '%s' "$1" | sha256sum 2>/dev/null | awk '{print $1}' || true)
  [ -n "$h" ] || h=$(printf '%s' "$1" | shasum -a 256 | awk '{print $1}')
  printf '%s' "$h"
}

preflight() {
  local ctx="$1" kc="$KUBECONFIG_FILE" deny="$KIT_DIR/deny-servers.sha256" allow="$KIT_DIR/dev-clusters.sha256"
  [ -n "$ctx" ] || preflight_refuse "no --context given; the current context is never used"
  [ -n "$kc" ] && [ -r "$kc" ] || preflight_refuse "no readable --kubeconfig given"
  [ -r "$deny" ] || preflight_refuse "deny list $deny is missing"
  [ -r "$allow" ] || preflight_refuse "dev cluster list $allow is missing"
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
  [ -n "$uid" ] || preflight_refuse "empty kube-system UID read from '$ctx'"
  local uidsha
  uidsha=$(preflight_sha "$uid")
  if grep -q "^uid $uidsha\$" "$deny"; then
    preflight_refuse "the cluster's kube-system UID is on the deny list (the cluster itself, whatever its address)"
  fi
  # A UID that is on the deny list must never be on the dev list either (checked for the whole file,
  # not only for this cluster, so a bad edit of dev-clusters.sha256 refuses every run).
  if awk 'NR == FNR { if ($1 == "uid") d[$2] = 1; next } $1 == "uid" && ($2 in d) {f = 1} END {exit !f}' "$deny" "$allow"; then
    preflight_refuse "dev-clusters.sha256 lists a kube-system UID that is on the deny list"
  fi
  # Known dev cluster (SQLOP-18): its UID hash is listed with the cluster name of this context. Such a
  # cluster may hold the old operator's namespaces and CRDs; every other check still applies. A listed
  # UID reached through another cluster name is refused: the name and the UID must agree.
  local devname known_dev=0
  devname=$(awk -v h="$uidsha" '$1 == "uid" && $2 == h {print $3; exit}' "$allow")
  if [ -n "$devname" ]; then
    [ "$devname" = "$cluster" ] || preflight_refuse "the kube-system UID is listed in dev-clusters.sha256 for cluster '$devname', but context '$ctx' names cluster '$cluster'"
    known_dev=1
  fi
  local nslist n
  nslist=$("${kk[@]}" get namespaces -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}') ||
    preflight_refuse "cannot list namespaces of '$ctx'"
  local coexist=""
  for n in $PREFLIGHT_OLD_TIER_NAMESPACES; do
    if printf '%s\n' "$nslist" | grep -qx "$n"; then
      [ "$known_dev" = 1 ] || preflight_refuse "namespace $n exists (the old SQL tier, as in production) and the cluster is not a listed dev cluster (dev-clusters.sha256)"
      coexist="$coexist $n"
    fi
  done
  local tenants
  tenants=$(printf '%s\n' "$nslist" | grep -c '^tenant-' || true)
  if [ "$tenants" -gt "$PREFLIGHT_TENANT_NS_MAX" ]; then
    preflight_refuse "$tenants namespaces named tenant-* (more than $PREFLIGHT_TENANT_NS_MAX): this looks like production"
  fi
  # A CRD of the production operator's group (v0.46, PROD_OPERATOR_GROUP in common.sh) or of this operator's
  # pre-rename group refuses the cluster even when no object of it exists: the CRD names are checked,
  # not the objects.
  local crds
  crds=$("${kk[@]}" get crd -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}') ||
    preflight_refuse "cannot list CRDs of '$ctx'"
  # The pre-rename group is refused everywhere. The old operator's group is accepted only on a listed
  # dev cluster (where the old tier is the thing the SQLOP-18 rehearsal moves databases off).
  if printf '%s\n' "$crds" | grep -q "\.$(printf '%s' "$OLD_API_GROUP" | sed 's/\./\\./g')\$"; then
    preflight_refuse "the cluster has CRDs of the API group $OLD_API_GROUP (the pre-rename group)"
  fi
  if printf '%s\n' "$crds" | grep -q "\.$(printf '%s' "$PROD_OPERATOR_GROUP" | sed 's/\./\\./g')\$"; then
    [ "$known_dev" = 1 ] || preflight_refuse "the cluster has CRDs of the API group $PROD_OPERATOR_GROUP (the production operator's) and is not a listed dev cluster (dev-clusters.sha256)"
    coexist="$coexist CRDs:$PROD_OPERATOR_GROUP"
  fi
  # Positive marker: the owner marks a cluster as usable by the kit; production never carries it.
  local marker
  marker=$("${kk[@]}" -n "$PREFLIGHT_MARKER_NS" get configmap "$PREFLIGHT_MARKER_NAME" -o jsonpath='{.data.allowed}' 2>/dev/null || true)
  [ "$marker" = true ] || preflight_refuse "the cluster has no marker ConfigMap $PREFLIGHT_MARKER_NS/$PREFLIGHT_MARKER_NAME (allowed=true); the owner creates it once on a cluster the kit may use"

  KIT_PREFLIGHT_CONTEXT="$ctx"
  KIT_PREFLIGHT_SERVER="$norm"
  KIT_PREFLIGHT_KUBECONFIG="$kc"
  KIT_PREFLIGHT_KNOWN_DEV="$known_dev"
  printf 'preflight ok: context %s (%s namespaces, %s tenant-*, marker present%s)\n' "$ctx" "$(printf '%s\n' "$nslist" | grep -c .)" "$tenants" \
    "$([ "$known_dev" = 1 ] && printf '; listed dev cluster %s; coexisting with the old tier:%s' "$cluster" "${coexist:- nothing}")" >&2
}
