#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/test-chart.sh CHART NAMESPACE GOLDEN...: lints the chart and renders
# it with its default values (unless SKIP_DEFAULTS=1) and with each
# ci/*-values.yaml, validates every render against the Kubernetes 1.33
# schemas with kubeconform ($ECTOBASE_K8S_SCHEMAS, set by the dev shell),
# and compares the render of each ci/GOLDEN-values.yaml with
# deploy/helm/testdata/<chart>-GOLDEN.golden.yaml; UPDATE_GOLDEN=1
# rewrites them. Kinds the schemas lack are skipped: CustomResourceDefinition
# (missing from the 1.33 strict schemas) and cert-manager's.
set -euo pipefail

usage="usage: hack/test-chart.sh CHART NAMESPACE GOLDEN..."
chart=${1:?$usage}
namespace=${2:?$usage}
shift 2
[ $# -gt 0 ] || { echo "$usage" >&2; exit 2; }
schemas=${ECTOBASE_K8S_SCHEMAS:?the Kubernetes JSON schemas: run this in the dev shell}
name=$(basename "$chart")
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

sets=()
[ "${SKIP_DEFAULTS:-}" = 1 ] || sets+=("")
for f in "$chart"/ci/*-values.yaml; do sets+=("$f"); done

renders=()
for i in "${!sets[@]}"; do
  values=()
  [ -n "${sets[$i]}" ] && values=(-f "${sets[$i]}")
  echo ">> helm lint ${sets[$i]:-(defaults)}"
  helm lint --strict "$chart" "${values[@]}"
  helm template "$name" "$chart" --namespace "$namespace" --include-crds "${values[@]}" > "$tmp/$i.yaml"
  renders+=("$tmp/$i.yaml")
done
kubeconform -strict -summary -kubernetes-version 1.33.0 \
  -schema-location "$schemas/{{.NormalizedKubernetesVersion}}-standalone{{.StrictSuffix}}/{{.ResourceKind}}{{.KindSuffix}}.json" \
  -skip CustomResourceDefinition,Certificate,Issuer \
  "${renders[@]}"

failed=0
for g in "$@"; do
  golden=deploy/helm/testdata/$name-$g.golden.yaml
  helm template "$name" "$chart" --namespace "$namespace" -f "$chart/ci/$g-values.yaml" > "$tmp/golden-$g.yaml"
  if [ "${UPDATE_GOLDEN:-}" = 1 ]; then
    mkdir -p "$(dirname "$golden")"
    cp "$tmp/golden-$g.yaml" "$golden"
    echo "wrote $golden"
  elif ! diff -u "$golden" "$tmp/golden-$g.yaml"; then
    echo "$golden differs from the chart's render: check the diff, then make chart-golden" >&2
    failed=1
  fi
done
exit $failed
