#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/kind-smoke.sh: installs the chart into two new kind clusters with the
# images make images loaded, and deletes them again, also when a step fails:
#
# - central (the default profile, kube-apiserver with the user UID header,
#   hack/kind-central.yaml): waits until the APIServices are Available and
#   ectobase's kinds are served (the apiserver reaches etcd over TLS with
#   its client certificate), checks that etcd refuses a client without a
#   certificate and admits only the apiserver's pods (NetworkPolicy); an
#   operator creates ComputeCell cell-a, and the controller manager makes the cell's objects, each bound to the
#   cell's UID;
# - a cell (ci/cell-values.yaml's profile: certificates hack/cellpki issues,
#   the standalone cell-apiserver on a NodePort, a computelet Deployment for
#   the node, cell-a's broker with its credential agent, bootstrapped with
#   a token of ectobase-cell-agents/cell-a, and its cell scheduler and cell
#   controller manager, each under its own certificate): waits until the
#   cell-apiserver is ready, creates its CellConfiguration as the cell
#   admin (the installer's step), checks that its health paths answer
#   anonymously and nothing else does, sees the broker register the cell
#   (its CellIdentity's UID in central), renew the cell's heartbeat Lease
#   as that identity, turn Connected and HealthReported True, and record
#   the cell's execution authority on it; all three processes elected on
#   Leases of their own with distinct holders, both progress Leases renewed
#   by their election holders, and, with a Ready host the cell admin keeps,
#   its record's quarantine reported (SchedulingReady NoEligibleHosts, the host
#   quarantined) and RecoveryControllerReady True; the principal kept
#   from another cell's objects and from those of an earlier cell-a (another
#   UID), and the computelet scheduled on its node
#   (it has no providers to reach, so it may crash-loop);
# - then that a helm upgrade keeps every generated certificate, and that
#   Kubernetes' garbage collector deletes the cell's objects once its
#   ComputeCell is gone (the controller manager stopped, so it does not
#   delete them itself).
#
# KIND_CLUSTER (the central cluster's name; the cell's cluster's ends in
# -cell) and KIND_NODE_IMAGE override the clusters' names and node image.
set -euo pipefail

central=${KIND_CLUSTER:-ectobase-smoke}
cell_cluster=$central-cell
node_image=${KIND_NODE_IMAGE:-kindest/node:v1.33.12}
tag=$(nix eval --raw .#image-ectobase-apiserver.imageTag)
ns=ectobase-system
chart=deploy/helm/ectobase
tmp=$(mktemp -d)
central_kc=$tmp/central.kubeconfig
cell_kc=$tmp/cell.kubeconfig
cleanup() {
  kind delete cluster --name "$central" >/dev/null 2>&1 || true
  kind delete cluster --name "$cell_cluster" >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT

ck() { kubectl --kubeconfig "$central_kc" "$@"; }
pk() { kubectl --kubeconfig "$cell_kc" "$@"; } # the Kubernetes the cell runs in
fail() { echo "kind smoke: $*" >&2; exit 1; }
# absent ARGS...: central answers NotFound for the object kubectl get ARGS
# names (an error of another kind is no answer).
absent() { local out; out=$(ck get "$@" 2>&1) && return 1; grep -q NotFound <<<"$out"; }
# until_ok SECONDS WHAT CMD...: runs CMD every 2s until it succeeds, or fails
# the smoke test with WHAT after SECONDS.
until_ok() {
  local deadline=$((SECONDS + $1)) what=$2
  shift 2
  until "$@" >/dev/null 2>&1; do
    [ "$SECONDS" -lt "$deadline" ] || fail "$what"
    sleep 2
  done
}

kind create cluster --name "$central" --image "$node_image" --kubeconfig "$central_kc" \
  --config hack/kind-central.yaml --wait 120s
kind create cluster --name "$cell_cluster" --image "$node_image" --kubeconfig "$cell_kc" --wait 120s
for image in ectobase-etcd ectobase-apiserver ectobase-controller-manager; do
  kind load docker-image --name "$central" "ghcr.io/ectobase/$image:$tag"
done
for image in ectobase-etcd ectobase-apiserver ectobase-broker ectobase-cell-scheduler ectobase-cell-controller-manager ectobase-credential-agent ectobase-computelet; do
  kind load docker-image --name "$cell_cluster" "ghcr.io/ectobase/$image:$tag"
done

# Central.
helm install ectobase "$chart" --kubeconfig "$central_kc" --namespace "$ns" \
  --create-namespace --set image.tag="$tag" --wait --timeout 180s
for group in compute storage networking runtime; do
  ck wait --for=condition=Available --timeout=120s "apiservice/v1alpha1.$group.ectobase.dev"
done
ck get machines,machineclasses,computecells,volumes,networkattachmentclasses -A
ck --namespace "$ns" rollout status deployment/ectobase-controller-manager --timeout=60s
# The aggregated apiserver reads the UID header kube-apiserver publishes.
ck --namespace kube-system get configmap extension-apiserver-authentication \
  -o jsonpath='{.data.requestheader-uid-headers}' | grep -q X-Remote-Uid \
  || fail "extension-apiserver-authentication lists no requestheader-uid-headers"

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


# The cell in central: an operator creates ComputeCell cell-a, central's
# unit of compute placement; the controller manager makes the cell's
# principal, its agent, its heartbeat Lease and their Roles, each bound to
# the cell's UID (a label and an ownerReference).
ck apply -f - <<EOF
apiVersion: compute.ectobase.dev/v1alpha1
kind: ComputeCell
metadata:
  name: cell-a
  labels: {topology.ectobase.dev/zone: smoke}
EOF
cell_uid=$(ck get computecell cell-a -o jsonpath='{.metadata.uid}')
cell_objects=(
  "serviceaccount/cell-a -n ectobase-cells"
  "serviceaccount/cell-a -n ectobase-cell-agents"
  "lease/cell-cell-a -n ectobase-cells"
  "role/cell-cell-a-heartbeat -n ectobase-cells"
  "rolebinding/cell-cell-a-heartbeat -n ectobase-cells"
  "role/cell-cell-a-token -n ectobase-cells"
  "rolebinding/cell-cell-a-token -n ectobase-cells"
)
for obj in "${cell_objects[@]}"; do
  # shellcheck disable=SC2086 # "<kind>/<name> -n <namespace>" splits on purpose
  until_ok 60 "the controller manager does not make $obj" ck get $obj
  # shellcheck disable=SC2086
  bound=$(ck get $obj -o jsonpath='{.metadata.labels.compute\.ectobase\.dev/cell-uid} {.metadata.ownerReferences[?(@.kind=="ComputeCell")].uid}')
  [ "$bound" = "$cell_uid $cell_uid" ] || fail "$obj is bound to '$bound', want cell-a's UID $cell_uid (label and owner)"
done
echo "cell-a's objects are bound to its UID $cell_uid"

# The cell's credentials: central's CA, and the bootstrap token of the
# cell's agent, which may only request the cell principal's tokens.
central_server=$(kind get kubeconfig --internal --name "$central" | sed -n 's/^ *server: //p')
ck config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' | base64 -d > "$tmp/ca.crt"
ck --namespace ectobase-cell-agents create token cell-a --duration=1h > "$tmp/bootstrap-token"
pk create namespace "$ns"
pk --namespace "$ns" create secret generic ectobase-central-ca --from-file=ca.crt="$tmp/ca.crt"
pk --namespace "$ns" create secret generic ectobase-cell-bootstrap --from-file=token="$tmp/bootstrap-token"
pk label node "$cell_cluster-control-plane" ectobase.dev/host=true
# The cell (cell-apiserver spec §5, §7): installer-issued
# certificates, a standalone cell-apiserver on a NodePort, one computelet
# Deployment for the one node, whose storage address (the node's IP) its
# certificate names.
node=$cell_cluster-control-plane
cp_ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$node")
cell_server=https://$cp_ip:30443
cell_dir=$tmp/cell
go run ./hack/cellpki --out "$cell_dir" --server "$cell_server" --san "$cp_ip" \
  --san "ectobase-apiserver.$ns.svc" --host "$node=$cp_ip"
cell_secret() { # NAME CERT
  pk --namespace "$ns" create secret generic "$1" \
    --from-file=tls.crt="$cell_dir/$2.crt" --from-file=tls.key="$cell_dir/$2.key" --from-file=ca.crt="$cell_dir/ca.crt"
}
cell_secret ectobase-cell-tls serving
cell_secret ectobase-cell-broker broker
cell_secret ectobase-cell-scheduler scheduler
cell_secret ectobase-cell-controller-manager controller-manager
cell_secret "ectobase-hypervisor-$node" "hypervisor-$node"
# The cell profile with generated etcd certificates (ci/cell-values.yaml
# supplies them for the golden file), without waiting: the computelet has
# no providers to reach.
helm install ectobase "$chart" --kubeconfig "$cell_kc" --namespace "$ns" \
  -f "$chart/ci/cell-values.yaml" --set image.tag="$tag" \
  --set etcd.tls.existingSecret=,apiserver.etcdTLS.existingSecret= \
  --set cell.server="$cell_server" --set cell.name=cell-a \
  --set cell.central.server="$central_server" \
  --set-json "cell.hosts=[{\"name\":\"$node\",\"node\":\"$node\",\"storageAddresses\":[\"$cp_ip\"]}]"
cellk() { kubectl --kubeconfig "$cell_dir/admin.kubeconfig" "$@"; }
for _ in $(seq 60); do cellk get --raw /readyz >/dev/null 2>&1 && break; sleep 5; done
cellk get --raw /readyz || fail "the cell-apiserver is not ready"
echo
# The installer configures the cell as its admin (cell-controllers spec
# §5.5): without it the broker binds nothing and reports no health.
cellk apply -f - <<EOF
apiVersion: runtime.ectobase.dev/v1alpha1
kind: CellConfiguration
metadata: {name: local}
spec:
  lostHostQuarantine: 3h
  hostGracePeriod: 2m
  maxClockSkew: 2s
  activationMargin: 10s
EOF
# The health paths answer anonymously; everything else needs a certificate.
curl -fsS --cacert "$cell_dir/ca.crt" "$cell_server/livez" >/dev/null || fail "the cell's /livez refuses an anonymous probe"
if curl -fsS --cacert "$cell_dir/ca.crt" "$cell_server/apis/runtime.ectobase.dev/v1alpha1/hosts" >/dev/null; then
  fail "the cell serves its hosts to an anonymous client"
fi
cellk get machineinstances.runtime.ectobase.dev,hosts.runtime.ectobase.dev -A
pk --namespace "$ns" rollout status deployment/ectobase-broker --timeout=120s

# Registration: central records the cell's CellIdentity, and the broker
# renews the heartbeat Lease as that identity.
until_ok 120 "the broker creates no CellIdentity local in the cell" \
  cellk get cellidentities.runtime.ectobase.dev local
identity=$(cellk get cellidentities.runtime.ectobase.dev local -o jsonpath='{.metadata.uid}')
registered() {
  [ "$(ck get computecell cell-a -o jsonpath='{.status.registration.cellIdentityUID}')" = "$identity" ] &&
    [ "$(ck get computecell cell-a -o jsonpath='{.status.conditions[?(@.type=="Registered")].status}')" = True ]
}
until_ok 120 "cell-a is not Registered with its CellIdentity $identity" registered
echo "cell-a is registered as CellIdentity $identity"
holder() { [ "$(ck --namespace ectobase-cells get lease cell-cell-a -o jsonpath='{.spec.holderIdentity}')" = "$identity" ]; }
until_ok 60 "the broker does not renew cell-a's heartbeat Lease as $identity" holder
condition_true() { [ "$(ck get computecell cell-a -o jsonpath="{.status.conditions[?(@.type==\"$1\")].status}")" = True ]; }
until_ok 120 "cell-a is not Connected" condition_true Connected
until_ok 120 "cell-a has not HealthReported" condition_true HealthReported
# Execution authority (M2): the broker renews it with the heartbeat once it
# synchronized with central; nothing declared the cell lost.
authorized() { [ -n "$(cellk get cellidentities.runtime.ectobase.dev local -o jsonpath='{.status.authority.validUntil}')" ]; }
until_ok 120 "cell-a's broker records no execution authority" authorized
[ -z "$(ck --namespace ectobase-cells get lease cell-cell-a -o jsonpath='{.metadata.annotations.compute\.ectobase\.dev/lost}')" ] \
  || fail "cell-a's heartbeat Lease carries a loss marker"
echo "cell-a holds execution authority until $(cellk get cellidentities.runtime.ectobase.dev local -o jsonpath='{.status.authority.validUntil}')"
ck get computecell cell-a -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}{"\n"}{end}'
cellk --namespace ectobase-election get lease -o name | grep -q . || fail "the broker holds no election Lease in the cell"

# The cell's three processes (cell-controllers spec §5.1): each elected on
# its own Lease, under its own certificate; the scheduler's and the
# controller manager's progress Leases renewed, held by their election
# holders; the broker reports both processes operational.
pk --namespace "$ns" rollout status deployment/ectobase-cell-scheduler --timeout=120s
pk --namespace "$ns" rollout status deployment/ectobase-cell-controller-manager --timeout=120s
lease_field() { cellk --namespace ectobase-election get lease "$1" -o jsonpath="{.spec.$2}" 2>/dev/null; }
elected() { [ -n "$(lease_field "$1" holderIdentity)" ]; }
for lease in ectobase-broker.ectobase.dev ectobase-cell-scheduler.ectobase.dev ectobase-cell-controller-manager.ectobase.dev; do
  until_ok 120 "no process holds the election Lease $lease" elected "$lease"
done
holders=$(for lease in ectobase-broker.ectobase.dev ectobase-cell-scheduler.ectobase.dev ectobase-cell-controller-manager.ectobase.dev; do
  lease_field "$lease" holderIdentity; echo; done | sort -u | grep -c .)
[ "$holders" = 3 ] || fail "the three election Leases have $holders distinct holders, want 3"
progress_of() { # PROCESS: its progress Lease is held by its election holder
  [ "$(lease_field "$1-progress" holderIdentity)" = "$(lease_field "$1.ectobase.dev" holderIdentity)" ]
}
for p in ectobase-cell-scheduler ectobase-cell-controller-manager; do
  until_ok 120 "$p's progress Lease is not held by its election holder" progress_of "$p"
  first=$(lease_field "$p-progress" renewTime)
  renewed() { [ "$(lease_field "$p-progress" renewTime)" != "$first" ]; }
  until_ok 30 "$p does not renew its progress Lease" renewed
  echo "$p elected as $(lease_field "$p.ectobase.dev" holderIdentity), progress Lease renewed"
done

# A Ready host: the smoke's computelet has no providers and may never turn
# Ready, so the cell admin keeps a Ready Host of the cell and renews its
# Lease, as a computelet would. No computelet reports its inventory, so its
# allocation record stays quarantined (InventoryPending): the broker reports
# it quarantined and SchedulingReady False with NoEligibleHosts, a reason it
# gives only once the cell scheduler is elected, progressing and configured.
cellk apply -f - <<EOF
apiVersion: runtime.ectobase.dev/v1alpha1
kind: Host
metadata:
  name: smoke-host
spec:
  resources: {cpu: "1", memory: 1Gi}
EOF
cellk patch hosts.runtime.ectobase.dev smoke-host --subresource=status --type=merge -p \
  "{\"status\":{\"conditions\":[{\"type\":\"Ready\",\"status\":\"True\",\"reason\":\"Smoke\",\"message\":\"the smoke test's host\",\"lastTransitionTime\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}]}}"
# The Lease is held by the Host's incarnation and a computelet session
# (<hostUID>/<sessionUID>): a Lease is evidence only for the incarnation it
# names.
smoke_holder="$(cellk get hosts.runtime.ectobase.dev smoke-host -o jsonpath='{.metadata.uid}')/0f6c1e2a-8a3b-4c5d-9e7f-102030405060"
renew_smoke_host() {
  while true; do
    cellk apply -f - >/dev/null 2>&1 <<EOF || true
apiVersion: coordination.k8s.io/v1
kind: Lease
metadata: {name: smoke-host, namespace: ectobase-system}
spec:
  holderIdentity: $smoke_holder
  leaseDurationSeconds: 40
  renewTime: "$(date -u +%Y-%m-%dT%H:%M:%S.%6NZ)"
EOF
    sleep 2
  done
}
renew_smoke_host &
renewer=$!
trap 'kill "$renewer" 2>/dev/null || true; cleanup' EXIT
no_eligible_host() {
  [ "$(ck get computecell cell-a -o jsonpath="{.status.conditions[?(@.type==\"SchedulingReady\")].reason}")" = NoEligibleHosts ] &&
    [ "$(ck get computecell cell-a -o jsonpath="{.status.health.hosts.quarantined}")" -ge 1 ] &&
    [ "$(ck get computecell cell-a -o jsonpath="{.status.health.hosts.ready}")" -ge 1 ]
}
deadline=$((SECONDS + 180))
until no_eligible_host 2>/dev/null; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    ck get computecell cell-a -o jsonpath='{.status.health}{"\n"}{range .status.conditions[*]}{.type}={.status} {.reason}: {.message}{"\n"}{end}' >&2 || true
    cellk get hostallocations.runtime.ectobase.dev -o yaml >&2 || true
    fail "cell-a does not report its Ready host's quarantined record (SchedulingReady NoEligibleHosts)"
  fi
  sleep 2
done
until_ok 120 "cell-a is not RecoveryControllerReady" condition_true RecoveryControllerReady
kill "$renewer" 2>/dev/null || true
ck get computecell cell-a -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}{"\n"}{end}'

# Isolation: the principal reads its own cell, but not a grant of another
# cell, nor one of an earlier cell-a (its cellRef names cell-a with another
# UID: a cell recreated under a name inherits nothing), both NotFound (no
# existence oracle); its selected list leaves the earlier cell-a's grant
# out; and it cannot list grants without its cell's selector (Forbidden).
ck create namespace smoke
smoke_grant() { # NAME CELL CELL_UID: an instance and its VolumeAttachment assigned to CELL
  ck apply -f - <<EOF2
apiVersion: runtime.ectobase.dev/v1alpha1
kind: MachineInstance
metadata:
  name: $1.e1
  namespace: smoke
  labels: {runtime.ectobase.dev/cell: $2}
spec:
  machineRef: {name: $1}
  epoch: 1
  role: Active
  class: {name: small}
  cellRef: {name: $2, uid: $3}
EOF2
  local uid
  uid=$(ck --namespace smoke get machineinstance "$1.e1" -o jsonpath='{.metadata.uid}')
  ck apply -f - <<EOF2
apiVersion: runtime.ectobase.dev/v1alpha1
kind: VolumeAttachment
metadata:
  name: va-$1
  namespace: smoke
  labels: {runtime.ectobase.dev/cell: $2}
spec:
  volumeRef: {name: vol-$1}
  instanceName: $1.e1
  instanceUID: $uid
  volume: vol-$1
  epoch: 1
  mode: Active
  cellRef: {name: $2, uid: $3}
EOF2
}
smoke_grant web-x cell-x 7c0f4c8e-0000-4000-8000-000000000001
smoke_grant web-old cell-a 7c0f4c8e-0000-4000-8000-000000000002
central_url=$(ck config view --minify -o jsonpath='{.clusters[0].cluster.server}')
cat > "$tmp/principal.kubeconfig" <<EOF
apiVersion: v1
kind: Config
clusters:
  - name: central
    cluster: {server: "$central_url", certificate-authority: "$tmp/ca.crt"}
users:
  - name: cell-a
    user: {token: "$(ck --namespace ectobase-cells create token cell-a --duration=10m)"}
contexts:
  - name: central
    context: {cluster: central, user: cell-a}
current-context: central
EOF
prk() { kubectl --kubeconfig "$tmp/principal.kubeconfig" "$@"; }
prk get computecell cell-a -o name >/dev/null || fail "cell-a's principal cannot read its ComputeCell"
for va in va-web-x va-web-old; do
  if out=$(prk --namespace smoke get volumeattachments.runtime.ectobase.dev "$va" 2>&1); then
    fail "cell-a's principal reads $va, which is not assigned to it"
  fi
  grep -q NotFound <<<"$out" || fail "cell-a's principal is answered '$out' for $va, want NotFound"
done
listed=$(prk --namespace smoke get volumeattachments.runtime.ectobase.dev -l runtime.ectobase.dev/cell=cell-a -o name) \
  || fail "cell-a's principal cannot list its cell's VolumeAttachments"
[ -z "$listed" ] || fail "cell-a's principal lists '$listed', assigned to an earlier cell-a"
if out=$(prk --namespace smoke get volumeattachments.runtime.ectobase.dev 2>&1); then
  fail "cell-a's principal lists VolumeAttachments without its cell's selector"
fi
grep -q Forbidden <<<"$out" || fail "cell-a's principal is answered '$out' for an unselected list, want Forbidden"
echo "cell-a's principal: cell-x's and an earlier cell-a's grants NotFound and unlisted, an unselected list Forbidden"

computelet_node=$(pk --namespace "$ns" get pods -l app.kubernetes.io/component=computelet -o jsonpath='{.items[*].spec.nodeName}')
[ "$computelet_node" = "$node" ] || fail "the computelet is scheduled on '$computelet_node', want $node"

# A helm upgrade keeps the generated certificates.
secrets=(ectobase-apiserver-tls ectobase-etcd-tls ectobase-etcd-client-tls)
certs() { for s in "${secrets[@]}"; do ck --namespace "$ns" get secret "$s" -o jsonpath='{.data}'; echo; done; }
before=$(certs)
helm upgrade ectobase "$chart" --kubeconfig "$central_kc" --namespace "$ns" \
  --set image.tag="$tag" --wait --timeout 180s
[ "$(certs)" = "$before" ] || fail "helm upgrade changed the certificates"
ca=$(ck --namespace "$ns" get secret ectobase-apiserver-tls -o jsonpath='{.data.ca\.crt}')
for group in compute storage networking runtime; do
  [ "$(ck get apiservice "v1alpha1.$group.ectobase.dev" -o jsonpath='{.spec.caBundle}')" = "$ca" ] \
    || fail "the APIService of $group lost the serving certificate's CA"
done
ck get machines -A

# Garbage collection: with the controller manager stopped (it would delete
# the cell's objects itself, at the finalizer), the ComputeCell is deleted
# and its finalizer dropped by hand; Kubernetes' garbage collector deletes
# every object whose owner it was.
ck --namespace "$ns" scale deployment/ectobase-controller-manager --replicas=0
ck --namespace "$ns" wait --for=delete pod -l app.kubernetes.io/component=controller-manager --timeout=60s
ck delete computecell cell-a --wait=false
ck patch computecell cell-a --type=json -p '[{"op":"remove","path":"/metadata/finalizers"}]'
until_ok 60 "ComputeCell cell-a is not deleted" absent computecell cell-a
for obj in "${cell_objects[@]}"; do
  # shellcheck disable=SC2086
  until_ok 120 "the garbage collector does not delete $obj" absent $obj
done
echo "the garbage collector deleted cell-a's objects"
echo "kind smoke: ok ($tag)"
