#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/kind-smoke.sh: installs the chart's default (central) profile into a
# new kind cluster with the images make images loaded, waits until the
# APIServices are Available and ectobase's kinds are served, and deletes
# the cluster again, also when a step fails. KIND_CLUSTER and
# KIND_NODE_IMAGE override the cluster's name and node image.
set -euo pipefail

cluster=${KIND_CLUSTER:-ectobase-smoke}
node_image=${KIND_NODE_IMAGE:-kindest/node:v1.33.12}
tag=$(nix eval --raw .#image-ectobase-apiserver.imageTag)
KUBECONFIG=$(mktemp)
export KUBECONFIG
cleanup() {
  kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
  rm -f "$KUBECONFIG"
}
trap cleanup EXIT

kind create cluster --name "$cluster" --image "$node_image" --wait 120s
for image in ectobase-etcd ectobase-apiserver ectobase-controller-manager; do
  kind load docker-image --name "$cluster" "ghcr.io/ectobase/$image:$tag"
done
helm install ectobase deploy/helm/ectobase --namespace ectobase-system \
  --create-namespace --set image.tag="$tag" --wait --timeout 180s
for group in compute storage runtime; do
  kubectl wait --for=condition=Available --timeout=120s "apiservice/v1alpha1.$group.ectobase.dev"
done
kubectl get machines,machineclasses,machinepools,volumes -A
kubectl --namespace ectobase-system rollout status deployment/ectobase-controller-manager --timeout=60s
echo "kind smoke: ok ($tag)"
