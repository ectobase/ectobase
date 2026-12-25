#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/cert-manager-smoke.sh: a cell's certificates from a real cert-manager
# (docs/deployment.md, "A cell"), in a new kind cluster that is deleted again,
# also when a step fails. The chart tests issue what cert-manager would; this
# checks that cert-manager does. It installs the chart with certManager.enabled
# and runs the cell-apiserver, the cell scheduler and the cell controller
# manager (no central, no plugins, so neither broker nor computelet), then:
#
# - every Certificate turns Ready, the cell admits each client certificate and
#   refuses the volume plugin's, and the three processes reach the cell;
# - a renewal of every certificate gives a new key, the cell-apiserver serves
#   its new one, and nothing restarts; a renewal of the CA keeps its key, and
#   certificates from before and after it verify under both CA certificates;
# - the cell's CA gets a new key, upgrade by upgrade, while requests go on.
#
# The images are those make images loads. KIND_CLUSTER overrides the cluster's
# name; KEEP=1 keeps the cluster.
set -euo pipefail

version=v1.22.0
manifest_sha256=31988d40b809e2a07393c3fbcb954601bc262fb50e2c6bfb394f8acf57a348fd
declare -A digests=(
  [controller]=sha256:cf1702d844d598bb53e8a4dd4effe4f841b3794859283f82fb8f450dd0e46802
  [cainjector]=sha256:bdadc8b553f396f148ad62586b573f8faf47a1e4fc4891114374e1ac387aa7ca
  [webhook]=sha256:22153db422d5069ee492b77d62891e4b8b9ab9dd11f18eaee0ff24d4af89ee5b
)
cluster=${KIND_CLUSTER:-ectobase-certs}
node_image=${KIND_NODE_IMAGE:-kindest/node:v1.33.12}
tag=$(nix eval --raw .#image-ectobase-apiserver.imageTag)
ns=ectobase-system
chart=deploy/helm/ectobase
tmp=$(mktemp -d)
export KUBECONFIG=$tmp/kubeconfig
cleanup() {
  jobs -p | xargs -r kill 2>/dev/null || true
  [ "${KEEP:-}" = 1 ] || kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT

k() { kubectl --namespace "$ns" "$@"; }
say() { echo "[$SECONDS s] $*"; }
fail() {
  echo "cert-manager smoke: $*" >&2
  k get certificate,pods -o wide >&2 || true
  kubectl --namespace cert-manager logs deployment/cert-manager --tail=40 >&2 || true
  exit 1
}
until_ok() { # SECONDS WHAT CMD...
  local deadline=$((SECONDS + $1)) what=$2
  shift 2
  until "$@" >/dev/null 2>&1; do
    [ "$SECONDS" -lt "$deadline" ] || fail "$what"
    sleep 1
  done
}

kind create cluster --name "$cluster" --image "$node_image" --wait 120s
node=$cluster-control-plane
ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$node")
server=https://$ip:30443
for image in ectobase-etcd ectobase-apiserver ectobase-cell-scheduler ectobase-cell-controller-manager; do
  kind load docker-image --name "$cluster" "ghcr.io/ectobase/$image:$tag"
done

curl -sSfL -o "$tmp/cert-manager.yaml" "https://github.com/cert-manager/cert-manager/releases/download/$version/cert-manager.yaml"
echo "$manifest_sha256  $tmp/cert-manager.yaml" | sha256sum --check --quiet
for i in "${!digests[@]}"; do
  sed -i "s#\(quay.io/jetstack/cert-manager-$i:$version\)\"#\1@${digests[$i]}\"#" "$tmp/cert-manager.yaml"
done
kubectl apply -f "$tmp/cert-manager.yaml" >/dev/null
for d in cert-manager cert-manager-cainjector cert-manager-webhook; do
  kubectl --namespace cert-manager rollout status "deployment/$d" --timeout=180s
done

# The chart, upgraded with other CAs later: chart install|upgrade SIGNER NAMES
helm_cell() {
  local verb=$1 signer=$2 names=$3
  helm "$verb" ectobase "$chart" --namespace "$ns" -f "$chart/ci/cell-certmanager-values.yaml" \
    --set image.tag="$tag" --set image.pullPolicy=Never --set cell.server="$server" \
    --set-json "cell.hosts=[{\"name\":\"host-1\",\"node\":\"$node\",\"storageAddresses\":[\"$ip\"]}]" \
    --set-json "cell.ca={\"names\":$names,\"signer\":\"$signer\"}"
}
kubectl create namespace "$ns" >/dev/null
# The webhook answers a little after its Deployment is available.
issuer() {
  k create --dry-run=server -f - <<<'{"apiVersion":"cert-manager.io/v1","kind":"Issuer","metadata":{"name":"probe"},"spec":{"selfSigned":{}}}'
}
until_ok 60 "cert-manager's webhook does not answer" issuer
helm_cell install a '["a"]' >/dev/null
say "chart installed"
certificates() { k get certificate -o name; }
leaves=(ectobase-cell-tls ectobase-cell-broker ectobase-cell-scheduler ectobase-cell-controller-manager ectobase-hypervisor-host-1 ectobase-volumeplugin-host-1)
processes=(apiserver cell-scheduler cell-controller-manager)
ready() { k wait certificate --all --for=condition=Ready --timeout=120s >/dev/null || fail "not every Certificate is Ready"; }
ready
[ "$(certificates | wc -l)" = 7 ] || fail "want 7 Certificates, have $(certificates)"
say "every Certificate is Ready"

# part SECRET FILE: a file of a Secret, on standard output.
part() { k get secret "$1" -o go-template="{{index .data \"$2\" | base64decode}}"; }
# fetch SECRET DIR: its three files in DIR.
fetch() { mkdir -p "$2"; for f in ca.crt tls.crt tls.key; do part "$1" "$f" > "$2/$f"; done; }
fingerprint() { openssl x509 -noout -fingerprint -sha256; }
public_key() { openssl x509 -noout -pubkey; }
# as DIR ARGS...: kubectl against the cell with the certificate in DIR.
as() {
  local dir=$1
  shift
  kubectl --kubeconfig /dev/null --server "$server" --certificate-authority "$dir/ca.crt" \
    --client-certificate "$dir/tls.crt" --client-key "$dir/tls.key" "$@"
}
served() { openssl s_client -connect "$ip:30443" </dev/null 2>/dev/null | fingerprint; }
issuer_of() { k get secret "$1" -o jsonpath='{.metadata.annotations.cert-manager\.io/issuer-name}'; }

for p in "${processes[@]}"; do
  k wait pod -l "app.kubernetes.io/component=$p" --for=jsonpath='{.status.phase}'=Running --timeout=120s >/dev/null || fail "$p does not run"
done
k rollout status deployment/ectobase-apiserver --timeout=180s
say "the cell-apiserver is ready"

# clients: the cell admits every client certificate, and not the plugin's.
clients() {
  local s
  for s in "${leaves[@]}"; do
    [ "$s" != ectobase-cell-tls ] || continue
    fetch "$s" "$tmp/$s"
    if [ "$s" = ectobase-volumeplugin-host-1 ]; then
      if as "$tmp/$s" get --raw /apis >/dev/null 2>&1; then fail "the cell admits the volume plugin's certificate"; fi
    else
      as "$tmp/$s" get --raw /apis >/dev/null || fail "the cell refuses $s"
    fi
  done
}
clients
# The cell's configuration, by a cell admin with a certificate of its own.
kubectl apply -f - >/dev/null <<YAML
apiVersion: cert-manager.io/v1
kind: Certificate
metadata: {name: ectobase-cell-admin, namespace: $ns}
spec:
  secretName: ectobase-cell-admin
  commonName: alice
  subject: {organizations: ["ectobase:cell-admins"]}
  usages: [digital signature, client auth]
  duration: 24h
  privateKey: {algorithm: ECDSA, size: 256, rotationPolicy: Always}
  issuerRef: {kind: Issuer, name: ectobase-cell-ca-a}
YAML
ready
fetch ectobase-cell-admin "$tmp/admin"
as "$tmp/admin" apply -f - >/dev/null <<YAML
apiVersion: runtime.ectobase.dev/v1alpha1
kind: CellConfiguration
metadata: {name: local}
spec: {hostGracePeriod: 2m, maxClockSkew: 2s, activationMargin: 10s}
YAML
k delete certificate/ectobase-cell-admin secret/ectobase-cell-admin >/dev/null
rolled() { # every process has the present pod template, and is ready
  local p
  for p in "${processes[@]}"; do
    k rollout status "deployment/ectobase-$p" --timeout=180s >/dev/null || fail "$p does not roll out"
  done
}
rolled
# election PROCESS: when it last renewed its election Lease in the cell.
election() { as "$tmp/$1" --namespace ectobase-election get lease "$1.ectobase.dev" -o jsonpath='{.spec.renewTime}' 2>/dev/null; }
# working: both processes renew their Leases.
working() {
  local p before
  for p in ectobase-cell-scheduler ectobase-cell-controller-manager; do
    before=$(election "$p" || true)
    renewed() { local now; now=$(election "$p") && [ -n "$now" ] && [ "$now" != "$before" ]; }
    until_ok 90 "$p does not renew its election Lease" renewed
  done
}
working
say "the cell admits the clients' certificates; scheduler and controller manager are elected"

# The Issuer's name on each Secret: the chart decides by it what it refuses.
for s in "${leaves[@]}"; do
  [ "$(issuer_of "$s")" = ectobase-cell-ca-a ] || fail "$s says it is from '$(issuer_of "$s")'"
done

# renew CERTIFICATE: what cmctl renew does.
renew() {
  k patch certificate "$1" --subresource=status --type=json -p \
    "[{\"op\":\"add\",\"path\":\"/status/conditions/-\",\"value\":{\"type\":\"Issuing\",\"status\":\"True\",\"reason\":\"ManuallyTriggered\",\"message\":\"smoke\",\"lastTransitionTime\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}}]" >/dev/null
}
changed() { [ "$(part "$1" tls.crt | fingerprint)" != "$2" ]; } # SECRET FINGERPRINT
pods() { # every pod of the three processes: its UID and restarts
  local p
  for p in "${processes[@]}"; do
    k get pods -l "app.kubernetes.io/component=$p" -o jsonpath='{range .items[*]}{.metadata.uid} {.status.containerStatuses[0].restartCount}{"\n"}{end}'
  done
}

# The CA, with its key.
pods_before=$(pods)
part ectobase-cell-ca-a tls.crt > "$tmp/ca-old.crt"
part ectobase-cell-scheduler tls.crt > "$tmp/leaf-old.crt"
renew ectobase-cell-ca-a
until_ok 60 "the CA is not renewed" changed ectobase-cell-ca-a "$(fingerprint < "$tmp/ca-old.crt")"
part ectobase-cell-ca-a tls.crt > "$tmp/ca-new.crt"
[ "$(public_key < "$tmp/ca-old.crt")" = "$(public_key < "$tmp/ca-new.crt")" ] || fail "the CA has another key after its renewal"
say "the CA is renewed with its key"
# Everything else, with a new key.
started=$SECONDS
declare -A old
for s in "${leaves[@]}"; do old[$s]=$(part "$s" tls.crt | fingerprint); done
key_before=$(part ectobase-cell-tls tls.crt | public_key)
for s in "${leaves[@]}"; do renew "$s"; done
for s in "${leaves[@]}"; do until_ok 60 "$s is not renewed" changed "$s" "${old[$s]}"; done
say "all are renewed, after $((SECONDS - started)) s"
[ "$(part ectobase-cell-tls tls.crt | public_key)" != "$key_before" ] || fail "the serving certificate has its old key"
part ectobase-cell-scheduler tls.crt > "$tmp/leaf-new.crt"
for ca in old new; do
  for leaf in old new; do
    openssl verify -CAfile "$tmp/ca-$ca.crt" "$tmp/leaf-$leaf.crt" >/dev/null || fail "the $leaf certificate does not verify under the $ca CA certificate"
  done
done
serves_new() { [ "$(served)" = "$(part ectobase-cell-tls tls.crt | fingerprint)" ]; }
until_ok 180 "the cell-apiserver does not serve its new certificate" serves_new
say "the cell-apiserver serves the new one, $((SECONDS - started)) s after the renewal"
clients
working
[ "$(pods)" = "$pods_before" ] || fail "a pod restarted for a renewal: before
$pods_before
after
$(pods)"
say "nothing restarted"

# A new key for the CA.
refused() { # WANT SIGNER NAMES
  local out
  if out=$(helm_cell upgrade "$2" "$3" 2>&1); then fail "the upgrade to signer $2, names $3 is not refused"; fi
  grep -qF "$1" <<<"$out" || fail "the upgrade to signer $2, names $3: $out"
}
refused 'do not have CA "b" yet' b '["a","b"]'
helm_cell upgrade a '["a","b"]' >/dev/null
ready
refused 'do not have CA "b" yet' b '["a","b"]'
helm_cell upgrade a '["a","b"]' >/dev/null
k get configmap ectobase-cell-ca -o jsonpath='{.data.ca\.crt}' > "$tmp/both.crt"
[ "$(grep -c BEGIN "$tmp/both.crt")" = 2 ] || fail "the bundle has not both CAs"
rolled
clients
working
fetch ectobase-cell-scheduler "$tmp/of-a"
say "every process has both CAs"
refused 'still has a certificate of CA "a"' b '["b"]'
refused 'not every cell and provider has CA "b" yet' b '["a","b"]'
# The broker of this cell never joins central, so its copy of the bundle is made here.
b_sum=$(k get secret ectobase-cell-ca-b -o go-template='{{index .data "tls.crt" | base64decode}}' | openssl x509 -outform DER | sha256sum | cut -d' ' -f1)
k patch configmap ectobase-central-trust --type merge \
  -p "{\"data\":{\"number\":\"2\",\"everywhere\":\"2\",\"cas.json\":\"[{\\\"owner\\\":\\\"cell/cell-a/uid\\\",\\\"number\\\":2,\\\"sha256\\\":\\\"$b_sum\\\"}]\"}}" >/dev/null
helm_cell upgrade b '["a","b"]' >/dev/null
from_b() { [ "$(issuer_of "$1")" = ectobase-cell-ca-b ]; }
for s in "${leaves[@]}"; do until_ok 60 "$s does not come from b" from_b "$s"; done
until_ok 180 "the cell-apiserver does not serve its certificate of b" serves_new
clients
working
say "b signs, everything works"
cp "$tmp/both.crt" "$tmp/of-a/ca.crt"
as "$tmp/of-a" get --raw /apis >/dev/null || fail "the cell refuses a certificate of a while the bundle has it"
helm_cell upgrade b '["b"]' >/dev/null
rolled
! k get configmap ectobase-cell-ca >/dev/null 2>&1 || fail "the bundle stays with one CA"
clients
working
if as "$tmp/of-a" get --raw /apis >/dev/null 2>&1; then fail "the cell still admits a certificate of a"; fi
say "a is gone"
echo "cert-manager smoke: ok (cert-manager $version, $tag)"
