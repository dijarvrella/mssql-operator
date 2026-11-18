#!/usr/bin/env bash
# Validate deploy/dev/rendered/*.yaml with kubeconform: Kubernetes kinds against the upstream
# schemas, the operator's kinds against JSON schemas taken from this repository's CRDs (CEL rules
# are not checked here; the kind workflow applies them to a real API server).
set -euo pipefail
root="$(cd "$(dirname "$0")/../../.." && pwd)"
schemas=$(mktemp -d); trap 'rm -rf "$schemas"' EXIT
for crd in "$root"/config/crd/bases/*.yaml; do
  kind=$(yq '.spec.names.kind | downcase' "$crd")
  for v in $(yq '.spec.versions[].name' "$crd"); do
    yq -o json ".spec.versions[] | select(.name == \"$v\") | .schema.openAPIV3Schema" "$crd" > "$schemas/${kind}_$v.json"
  done
done
kubeconform -strict -summary -skip CustomResourceDefinition -kubernetes-version "${K8S_SCHEMA_VERSION:-1.33.0}" \
  -schema-location default -schema-location "$schemas/{{ .ResourceKind }}_{{ .ResourceAPIVersion }}.json" \
  "$root"/deploy/dev/rendered/*.yaml
