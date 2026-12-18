#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/kind-smoke.sh: installs the chart into two new kind clusters with the
# images make images loaded, and deletes them again, also when a step fails:
#
# - central (the default profile, with brokerAccess for pool-a's broker):
#   waits until the APIServices are Available and ectobase's kinds are
#   served (the apiserver reaches etcd over TLS with its client
#   certificate), checks that etcd refuses a client without a certificate
#   and admits only the apiserver's pods (NetworkPolicy), and that a helm
#   upgrade keeps every generated certificate;
# - a pool cluster (ci/pool-values.yaml's profile: the runtime group, the
#   computelet, pool-a's broker reaching central with a requested token):
#   waits for its APIService and the broker, sees the broker renew pool-a's
#   Lease in central, and the computelet scheduled on the labelled node (it
#   has no providers to reach, so it may crash-loop).
#
# KIND_CLUSTER (the central cluster's name; the pool cluster's ends in
# -pool) and KIND_NODE_IMAGE override the clusters' names and node image.
set -euo pipefail

central=${KIND_CLUSTER:-ectobase-smoke}
pool=$central-pool
node_image=${KIND_NODE_IMAGE:-kindest/node:v1.33.12}
tag=$(nix eval --raw .#image-ectobase-apiserver.imageTag)
ns=ectobase-system
chart=deploy/helm/ectobase
tmp=$(mktemp -d)
central_kc=$tmp/central.kubeconfig
pool_kc=$tmp/pool.kubeconfig
cleanup() {
  kind delete cluster --name "$central" >/dev/null 2>&1 || true
  kind delete cluster --name "$pool" >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT

ck() { kubectl --kubeconfig "$central_kc" "$@"; }
pk() { kubectl --kubeconfig "$pool_kc" "$@"; }
fail() { echo "kind smoke: $*" >&2; exit 1; }

kind create cluster --name "$central" --image "$node_image" --kubeconfig "$central_kc" --wait 120s
kind create cluster --name "$pool" --image "$node_image" --kubeconfig "$pool_kc" --wait 120s
for image in ectobase-etcd ectobase-apiserver ectobase-controller-manager; do
  kind load docker-image --name "$central" "ghcr.io/ectobase/$image:$tag"
done
for image in ectobase-etcd ectobase-apiserver ectobase-broker ectobase-computelet; do
  kind load docker-image --name "$pool" "ghcr.io/ectobase/$image:$tag"
done

# Central.
helm install ectobase "$chart" --kubeconfig "$central_kc" --namespace "$ns" \
  --create-namespace --set image.tag="$tag" --set-json 'brokerAccess=["pool-a"]' --wait --timeout 180s
for group in compute storage networking runtime; do
  ck wait --for=condition=Available --timeout=120s "apiservice/v1alpha1.$group.ectobase.dev"
done
ck get machines,machineclasses,machinepools,volumes,networkattachmentclasses -A
ck --namespace "$ns" rollout status deployment/ectobase-controller-manager --timeout=60s

# etcd: TLS with client certificates only. etcdctl is next to etcd in its
# image.
etcdctl=$(dirname "$(docker image inspect -f '{{index .Config.Entrypoint 0}}' "ghcr.io/ectobase/ectobase-etcd:$tag")")/etcdctl
etcd_url=https://ectobase-etcd-0.ectobase-etcd.$ns.svc:2379
in_etcd() { ck --namespace "$ns" exec ectobase-etcd-0 -- "$etcdctl" --dial-timeout=5s --command-timeout=5s "$@"; }
in_etcd --endpoints=https://127.0.0.1:2379 --cacert=/etc/etcd/tls/ca.crt \
  --cert=/etc/etcd/tls/tls.crt --key=/etc/etcd/tls/tls.key endpoint health \
  || fail "etcd refuses a client with a certificate its CA signed"
if in_etcd --endpoints=https://127.0.0.1:2379 --cacert=/etc/etcd/tls/ca.crt endpoint health; then
  fail "etcd admits a client without a certificate"
fi
if in_etcd --endpoints=http://127.0.0.1:2379 endpoint health; then
  fail "etcd serves plain HTTP"
fi
# A pod with the apiserver's client certificate reaches etcd only with the
# apiserver's labels (the NetworkPolicy).
etcd_probe() { # NAME COMPONENT
  local overrides
  overrides=$(cat <<EOF
{"spec": {
  "securityContext": {"runAsUser": 65532, "runAsNonRoot": true, "fsGroup": 65532},
  "containers": [{
    "name": "$1", "image": "ghcr.io/ectobase/ectobase-etcd:$tag",
    "command": ["$etcdctl", "--endpoints=$etcd_url", "--dial-timeout=5s", "--command-timeout=5s",
      "--cacert=/tls/ca.crt", "--cert=/tls/tls.crt", "--key=/tls/tls.key", "endpoint", "health"],
    "volumeMounts": [{"name": "tls", "mountPath": "/tls", "readOnly": true}]
  }],
  "volumes": [{"name": "tls", "secret": {"secretName": "ectobase-etcd-client-tls"}}]
}}
EOF
)
  ck --namespace "$ns" run "$1" --image="ghcr.io/ectobase/ectobase-etcd:$tag" --restart=Never \
    --labels="app.kubernetes.io/instance=ectobase,app.kubernetes.io/component=$2" \
    --overrides="$overrides" --rm --attach --quiet --pod-running-timeout=60s
}
etcd_probe etcd-probe-apiserver apiserver || fail "a pod with the apiserver's labels does not reach etcd"
if etcd_probe etcd-probe-other other; then
  fail "a pod without the apiserver's labels reaches etcd"
fi

# Pool cluster: pool-a's broker reaches central with a requested token.
central_server=$(kind get kubeconfig --internal --name "$central" | sed -n 's/^ *server: //p')
ck --namespace "$ns" create token ectobase-broker-pool-a --duration=1h > "$tmp/token"
ck config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' | base64 -d > "$tmp/ca.crt"
cat > "$tmp/kubeconfig" <<EOF
apiVersion: v1
kind: Config
clusters:
  - name: central
    cluster:
      server: $central_server
      certificate-authority: /etc/ectobase/central/ca.crt
users:
  - name: broker
    user:
      tokenFile: /etc/ectobase/central/token
contexts:
  - name: central
    context: {cluster: central, user: broker}
current-context: central
EOF
pk create namespace "$ns"
pk --namespace "$ns" create secret generic central-kubeconfig \
  --from-file="$tmp/kubeconfig" --from-file="$tmp/token" --from-file="$tmp/ca.crt"
pk label node "$pool-control-plane" ectobase.dev/host=true
# The pool profile with generated certificates (ci/pool-values.yaml
# supplies some for the golden file), without waiting: the computelet has no
# providers to reach.
helm install ectobase "$chart" --kubeconfig "$pool_kc" --namespace "$ns" \
  -f "$chart/ci/pool-values.yaml" --set image.tag="$tag" \
  --set apiserver.tls.existingSecret=,apiserver.tls.caBundle=,etcd.tls.existingSecret=,apiserver.etcdTLS.existingSecret=
pk wait --for=condition=Available --timeout=180s apiservice/v1alpha1.runtime.ectobase.dev
pk get machineinstances,hosts -A
pk --namespace "$ns" rollout status deployment/ectobase-broker-pool-a --timeout=120s
for _ in $(seq 60); do
  holder=$(ck --namespace "$ns" get lease pool-pool-a -o jsonpath='{.spec.renewTime}' 2>/dev/null || true)
  [ -n "$holder" ] && break
  sleep 2
done
[ -n "${holder:-}" ] || fail "pool-a's broker does not renew pool-a's Lease in central"
echo "pool-a's Lease in central renewed at $holder"
node=$(pk --namespace "$ns" get pods -l app.kubernetes.io/component=computelet -o jsonpath='{.items[*].spec.nodeName}')
[ "$node" = "$pool-control-plane" ] || fail "the computelet is scheduled on '$node', want $pool-control-plane"

# A helm upgrade keeps the generated certificates.
secrets=(ectobase-apiserver-tls ectobase-etcd-tls ectobase-etcd-client-tls)
certs() { for s in "${secrets[@]}"; do ck --namespace "$ns" get secret "$s" -o jsonpath='{.data}'; echo; done; }
before=$(certs)
helm upgrade ectobase "$chart" --kubeconfig "$central_kc" --namespace "$ns" \
  --set image.tag="$tag" --set-json 'brokerAccess=["pool-a"]' --wait --timeout 180s
[ "$(certs)" = "$before" ] || fail "helm upgrade changed the certificates"
ca=$(ck --namespace "$ns" get secret ectobase-apiserver-tls -o jsonpath='{.data.ca\.crt}')
for group in compute storage networking runtime; do
  [ "$(ck get apiservice "v1alpha1.$group.ectobase.dev" -o jsonpath='{.spec.caBundle}')" = "$ca" ] \
    || fail "the APIService of $group lost the serving certificate's CA"
done
ck get machines -A
echo "kind smoke: ok ($tag)"
