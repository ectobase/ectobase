# Deploying ectobase

Core ships as container images and one Helm chart, `deploy/helm/ectobase`.
The images are built with Nix and tagged with the repository's revision
(a dirty tree's ends in `-dirty`):

```
make images        # build and docker load ghcr.io/ectobase/<binary>:<rev>
make test-images   # run each image's binary with --help
```

A dirty tree's tag stays the same however the tree changes (`<rev>-dirty`
until the next commit), so a rebuilt image does not reach running pods by
itself: with `imagePullPolicy: IfNotPresent` a node keeps the image it has.
Load the new image (`kind load docker-image`, or push it) and restart the
pods (`kubectl -n ectobase-system rollout restart deployment,statefulset`).
Commit before building images meant to last.

## Profiles

One chart serves both kinds of cluster; install it into `ectobase-system`,
the namespace of the hosts' Leases.

- **Central** (the defaults): etcd, the aggregated apiserver serving
  `compute`, `storage`, `networking` and `runtime` (`apiserver.mode:
  central`), the controller manager, and the cells' namespace and
  rights ([Cells](#cells)). Central's kube-apiserver must forward the user
  UID ([Central requirements](#central-requirements)).
- **A cell** (`ci/cell-values.yaml`, which also supplies etcd's certificate
  Secrets for the golden file: leave those out to have them generated): the
  cell's execution API, `apiserver.mode: cell`, `controllerManager.enabled:
  false`, `computelet.enabled: true` with `--cpu`, `--memory` and the
  machine runtime's endpoint, the hosts in `cell.hosts`, and the cell's
  broker. See [A cell](#a-cell).

`apiserver.mode: pool` (an aggregated runtime API, before cells) is gone and
fails the render: a cluster that ran it runs a cell. Recreate labs that ran
it; nothing migrates.

```
helm install ectobase deploy/helm/ectobase -n ectobase-system --create-namespace \
  --set image.tag=<rev> [-f my-values.yaml]
```

Every component's `flags` value holds its binary's flags by name, at the
binary's defaults (a test renders the chart and holds them to the binary,
and requires a value for every flag); each is rendered as one quoted arg.
`extraArgs` adds others (the zap logging flags, the generic apiserver's
flags).

Every pod runs with `seccompProfile: RuntimeDefault`; each component has a
`resources` value (requests and a memory limit; size them for your load).
The controller manager and the brokers are probed on their
`--health-probe-bind-address` port (liveness `/healthz`, readiness
`/readyz`).

## etcd

`etcd.enabled` (default) runs a single-member etcd (StatefulSet, a 4 GiB
PVC of the default StorageClass). `--quota-backend-bytes` is
`etcd.quotaBackendBytes` (2 GiB): at the quota etcd raises an alarm and
refuses writes instead of filling its volume; raise it together with
`etcd.persistence.size`, and keep it below. `etcd.persistence.enabled:
false` uses an emptyDir and is for tests only: a new pod starts empty.

etcd serves only TLS (`https://…:2379`) and only to clients with a
certificate its CA signed (`--client-cert-auth`); the apiserver presents
its client certificate (`--etcd-certfile`, `--etcd-keyfile`) and checks
etcd's against the same CA (`--etcd-cafile`). The chart generates the CA,
etcd's serving certificate (`<release>-etcd-tls`) and the apiserver's
client certificate (`<release>-etcd-client-tls`) once and keeps them on
upgrades; or supply both: `etcd.tls.existingSecret` and
`apiserver.etcdTLS.existingSecret` (Secrets with `ca.crt`, `tls.crt`,
`tls.key`; each `ca.crt` the CA of the other side's certificate). A
NetworkPolicy admits only the apiserver's pods to port 2379 (the probes'
port 2381 serves health and metrics); it takes a CNI that enforces
NetworkPolicies (kind's kindnet does).

Otherwise set `apiserver.etcdServers` to an etcd of your own, and
`apiserver.etcdTLS.existingSecret` for its client certificate (without it
the apiserver uses no TLS for etcd).

## The apiserver's serving certificate

Central's APIServices need the CA of the apiserver's certificate (a
cell's is issued by its own CA, see [A cell](#a-cell)). One of:
- by default the chart generates a CA and a certificate once, keeps them in
  the Secret `<release>-apiserver-tls`, and reuses them on upgrades;
- `apiserver.tls.existingSecret` (a `kubernetes.io/tls` Secret) with
  `apiserver.tls.caBundle` (base64 PEM of its CA);
- `certManager.enabled: true`: a self-signed cert-manager Issuer issues it
  and cert-manager's CA injector fills in the APIServices. It excludes
  `apiserver.tls.existingSecret` (the render fails with both).

The apiserver always gets the certificate as files: it cannot write its
own as non-root.

## Rotating the generated certificates

The generated certificates are valid for ten years and kept by every
upgrade. To replace them, delete their Secrets and upgrade; the upgrade
generates new ones (and the APIServices' new CA), then restart the pods so
that they load them:

```
kubectl -n ectobase-system delete secret ectobase-apiserver-tls   # the serving certificate
kubectl -n ectobase-system delete secret ectobase-etcd-tls ectobase-etcd-client-tls   # etcd's (both together)
helm upgrade ectobase deploy/helm/ectobase -n ectobase-system --reuse-values
kubectl -n ectobase-system rollout restart statefulset/ectobase-etcd deployment/ectobase-apiserver
```

etcd's two Secrets share their CA: delete both or neither (with only one
deleted the upgrade keeps neither, since it cannot sign a new certificate
with the kept CA, and generates both).

## A cell

A cell is central's unit of compute placement with its own execution API:
the cell-apiserver (`apiserver.mode:
cell`) serves the runtime group (without central's Fences) and Leases,
standalone on its own TLS endpoint, on its own etcd. Nothing of it is
aggregated into the kube-apiserver of the Kubernetes it runs in, which
only runs the pods. The cell's broker alone has rights there: it reads and updates
the one Secret `ectobase-cell-central`, in which it keeps the cell's certificate
for central, and the one ConfigMap `ectobase-central-trust`, its copy of [the CAs that
central hands out](#the-providers-ca). No other ServiceAccount's token is mounted.

```yaml
apiserver:
  mode: cell
controllerManager:
  enabled: false
certManager:
  enabled: true                     # cert-manager issues the cell's certificates
cell:
  name: cell-a                      # its ComputeCell in central
  server: https://<node IP>:30443   # what every cell client dials
  hostLabelKeys: [zone]             # labels a host may set besides the migration labels
  hostLeaseDuration: {min: 20s, max: 60s}   # must contain computelet.flags.lease-duration
  service: {type: NodePort, nodePort: 30443}
  tlsSecret: ectobase-cell-tls      # tls.crt, tls.key: serving; ca.crt: the cell CA
  brokerSecret: ectobase-cell-broker
  schedulerSecret: ectobase-cell-scheduler
  controllerManagerSecret: ectobase-cell-controller-manager
  hosts:
    - name: host-1                  # the Host's name: a DNS-1123 label
      node: worker-1                # the node its computelet runs on
      storageAddresses: [10.0.0.11] # the host's storage-network addresses
computelet:
  enabled: true
  flags: {cpu: "32", memory: 128Gi, ...}
```

The cell-apiserver is reached through its Service, a NodePort (30443 by
default) so that clients outside the pod network (the computelets run on
the host network) reach it at `cell.server`. Its readiness (`/readyz`) and
liveness (`/livez`) probes are anonymous; every other request needs a
client certificate of the cell's CA.

[Installing a cell](#installing-a-cell) has every step from an empty cluster.

**Certificates.** Every cell has a CA of its own; a certificate of another cell's
CA never authenticates, even for a host of the same name. The processes read
Secrets, whoever fills them. Each holds `tls.crt`, `tls.key` and the cell CA as
`ca.crt`:

| Secret | Certificate | CN | O |
|---|---|---|---|
| `cell.tlsSecret` (`ectobase-cell-tls`) | serving: a SAN for `cell.server`'s host | any | — |
| `cell.brokerSecret` (`ectobase-cell-broker`) | the broker | `ectobase:cell-broker` | exactly `ectobase:cell-broker` |
| `cell.schedulerSecret` (`ectobase-cell-scheduler`) | the cell scheduler | `ectobase:cell-scheduler` | exactly `ectobase:cell-scheduler` |
| `cell.controllerManagerSecret` (`ectobase-cell-controller-manager`) | the cell controller manager | `ectobase:cell-controller-manager` | exactly `ectobase:cell-controller-manager` |
| `ectobase-hypervisor-<host>`, per `cell.hosts` entry | the host's computelet; one IP SAN per storage address | `system:hypervisor:<host>` | exactly `ectobase:hypervisors` |
| the volume plugin's on the host, per host whose storage provider needs [release statements](#release-statements) | the host's volume plugin; extended key usage code signing, **not** client authentication | `system:volumeplugin:<host>` | exactly `ectobase:volume-plugins` |
| `ectobase-migration-<host>`, per host that migrates live | the host's machine runtime, for live migration; both server and client authentication, one IP SAN per address at which other hosts reach it (`migrationAddresses`, else the storage addresses). The cell-apiserver refuses it | `system:migration:<host>` | exactly `ectobase:migration` |
| the provider's, in central ([below](#a-provider-that-serves-cells-directly)) | a provider that serves the cell's own executions: `<enforcer>` is its name on a Fence, `volumepool/<pool>` or the network plugin's | `system:provider:<enforcer>` | exactly `ectobase:cell-providers` |
| (kept by the operator) | a cell admin | any | `ectobase:cell-admins` |
| (yours) | monitoring or support, which only reads: `/metrics`, and every object but VolumeAttachments, as those hold the volumes' credentials | any | `ectobase:cell-viewers` |

All are of the cell's CA but one: a provider's is of the [providers' CA](#the-providers-ca).
The cell takes nobody else from that CA, and no provider from its own.

**With cert-manager** (`certManager.enabled`; it has to be installed in the
cell's Kubernetes before the chart) the chart makes the CA, an `Issuer` for it in
the release's namespace, and a `Certificate` for every Secret of the table down
to those for live migration. An admin's or a viewer's you
[request yourself](#a-certificate-that-the-chart-does-not-make). The CA lives ten
years and is renewed after two thirds of them, with the key it has. All others live
90 days, and get a new key every 60. Watch for a `Certificate` that is not Ready:
when a renewal first fails, 30 days are left. A name in a certificate has at most
64 characters, so a host's has at most 44; the render fails for a longer one.
`helm uninstall` leaves the Secrets, and a new installation takes the same CA.

**With a PKI of your own** leave `certManager.enabled` off (the default). The chart
then makes no certificate and changes no Secret: fill the same ones, by the same
rules, and replace them in time. Nothing else is different. For the volume
plugin the Ceph chart mounts `ectobase-volumeplugin-<host>` (`tls.crt`,
`tls.key`), and for live migration the cloud-hypervisor chart mounts
`ectobase-migration-<host>`. Both charts go into the namespace of the cell's release.

A host's certificate names its storage addresses as IP SANs, and the cell
admits on its Host only addresses its certificate names (spec §4.2: a lost
host is fenced at them, so a host must not report another's). The chart
runs each computelet with exactly its entry's `storageAddresses` as
`--storage-address`, at most 16; a certificate of your own PKI has to name the
same. `hack/cellpki` issues a cell's certificates for tests, by the rules in
`internal/cellpki` (`go run ./hack/cellpki --out DIR --server URL --san IP --host
NAME=IP,...`; each `--host` also gets its volume plugin's, and the one for live
migration).

A provider serves a cell only if the CellIdentity behind the address that the cell
publishes has the UID of its ComputeCell. For any other it logs whose API it is, sets
`ectobase_provider_cell_misconfigured{cell}` to 1, writes nothing there and tries
again; its other cells are not affected. It never follows a redirect of a cell's
API, so `cell.server` must name the API itself.

A controller identity's CN is its one group (cell-controllers spec §5.2):
authentication refuses a certificate with two controller groups, a
controller group together with `ectobase:hypervisors` or
`ectobase:cell-admins`, a CN that is not its group, and the retired group
`ectobase:cell-controllers`.

Nothing restarts for a new certificate: replace the Secret. The kubelet updates
the mounted files within 1 to 1.5 minutes. The
cell-apiserver takes up its serving certificate and the cell CA bundle
(`--client-ca-file`) as soon as the kubelet has updated the mounted files, and
the providers' CA (`--provider-client-ca-file`) too.
Open connections go on; every request on them is verified against the
present bundle. The broker, the cell scheduler and the cell controller
manager name their certificates and the CA as files in the cell kubeconfig.
client-go uses a new certificate for the next connection and closes the open
ones within five minutes; it reads the CA file every five minutes.

A CA that is renewed with its old key can replace the old one at once: what
either of the two issued verifies against both. A CA with a new key has to be
in the bundle beside the old one, on both sides, before it issues anything:
[A new key for the cell's CA](#a-new-key-for-the-cells-ca).

**The computelets.** One Deployment per `cell.hosts` entry,
`<release>-computelet-<host>`: one replica, `strategy: Recreate`, pinned to
the entry's `node` (and `computelet.nodeSelector`), mounting only its own
host's Secret. A replacement pod started while its predecessor still
terminates (a pod deleted directly) waits for the host lock, an `flock` on
`--host-lock-file` (`/run/ectobase/computelet.lock`, on the host path the
providers' sockets share), before it reconciles anything.

**The cell's configuration** is the cluster-scoped `CellConfiguration`
`local` in the cell-apiserver (cell-controllers spec §5.5). The chart
cannot create objects in the cell-apiserver: the installer creates it, as
a cell admin, once the cell-apiserver is ready. A cell admin is its only
writer; the broker, the cell scheduler and the cell controller manager
read it. Without it each fails its readiness check `cell-configuration`
and logs that it is missing once a minute; the cell scheduler binds
nothing and the cell controller manager declares no host Lost. The broker
reports zero capacity for the cell, and its health report says `SchedulingReady=False` and
`ExecutionHealthy=Unknown`, both with reason `CellConfigurationMissing`,
with no host schedulable, so central places nothing in the cell.
Registration, the heartbeat (`Connected`), delivery and reflection go on,
and so does everything of the hostwatch that is not a loss decision: a
deleted Host's copies ask for recovery and their computelet holds are
released (a network grant's once it was cut off), copies bound to a Host already Lost ask for recovery, and
draining goes on.

```yaml
apiVersion: runtime.ectobase.dev/v1alpha1
kind: CellConfiguration
metadata: {name: local}
spec:
  hostGracePeriod: 2m      # > maxClockSkew; a host's Lease stays expired this long before it is Lost
  maxClockSkew: 2s         # > 0 and at most 1m
  activationMargin: 10s    # >= 0
```

A host that was declared Lost takes no new instance while it is Lost, and takes them
again as soon as it has returned. No waiting time is needed: a backend that cut a
host's run off keeps it cut off until there is evidence, and a host that returns
works under a new generation, which nothing blocks.

The host scheduler and the capacity report watch the configuration: once it is
created, every instance waiting for a host is looked
at again and the capacity is reported anew. The hostwatch reads the grace
period at its next look at each host; for a host whose Lease already
expired that is when it would have been Lost under the grace period it
last read. The hostwatch times a Lease by its own clock from the moment
it first saw each renewal, never by the renewTime the host wrote, and
reads the Lease past its cache before it decides. It records the decision
on the Lease itself, the annotation `runtime.ectobase.dev/lost`
(`<hostUID>/<sessionUID>@<resourceVersion>`), by an update conditional on
the resourceVersion it read: a renewal and the decision are writes of the
same key, so exactly one of them wins. Once the marker is on the Lease the
cell-apiserver refuses every renewal of that incarnation until the host
has returned (below), and it admits the Host's Lost only while the Lease
carries the marker. A host whose clock runs fast or slow is therefore
declared Lost exactly when it stops renewing for the Lease duration plus
the grace period, a host whose renewal commits first is never declared
Lost, and a host that never renewed a Lease of its incarnation is never
declared Lost.

A host that comes back is put back in service by itself. Its computelet
finds its renewal refused and repeats the marker on its Host
(`status.returnedFrom`). The hostwatch then sets
Lost=False/`HostReturned`, takes the marker off the Lease and withdraws the
recovery requests it made for that loss. Do not remove the marker or clear
Lost by hand: the hostwatch clears Lost only while the marker is there, so
without it Lost stays until you clear that too. A drain and
a Lost with another reason than `LeaseExpired` stay until whoever set them
takes them back.

A returned host keeps its VMs, but for those that were recovered elsewhere
meanwhile: these it ends, one by one, and lets go of their volumes and
interfaces. Until it has, it takes no new instance, and a VM that it kept gets no
further interface. The message of the waiting instance names what the host still
lets go of. If a host stays Lost with `Ready=False/GenerationEnded`, see [what to
do](operations.md#a-host-whose-generation-has-ended).

A host takes new instances, and counts as capacity and as `schedulable`,
only while its Lease is live (as the reader observes it), it is not Lost,
not draining, and `Ready=True`: a stale `Ready`
never makes up for an expired Lease. A Lease counts as live only once the
reader saw it renewed: after a broker start, a host counts again at its
computelet's next renewal (a quarter of the Lease duration), never by a
renewTime written before the start, which a computelet that died while
the cell was down may have left.

**The broker** (`<release>-broker`, one per cell) reaches the cell with
`cell.brokerSecret` through the ConfigMap `<release>-cell-kubeconfig` and
central as the cell's principal ([The broker and its
credentials](#the-broker-and-its-credentials)). It elects its leader on a
Lease in the cell's `ectobase-election`, creates no Namespaces (a cell has
none) and emits no Events.

### Installing a cell

From an empty Kubernetes to a cell that takes work. `C` is a kubectl context of
central, `A` one of the Kubernetes the cell runs in.

1. **Create the ComputeCell** in central. Its ranges are fixed from then on
   ([Cells](#cells)).

   ```sh
   kubectl --context C apply -f - <<EOF
   apiVersion: compute.ectobase.dev/v1alpha1
   kind: ComputeCell
   metadata: {name: cell-a}
   spec: {hostRanges: [10.0.0.0/24]}
   EOF
   ```

2. **Install cert-manager** in the cell's Kubernetes, as its documentation says.
   With a PKI of your own, fill the Secrets of [the table](#a-cell) instead, and
   leave out `certManager` below.

3. **Let the cell join central** ([The broker and its
   credentials](#the-broker-and-its-credentials)). `C.kubeconfig` is an
   administrator's kubeconfig of central; `--server` gives central's address if the
   cell reaches it by another one.

   ```sh
   kubectl --context A create namespace ectobase-system
   KUBECONFIG=C.kubeconfig hack/cell-join.sh cell-a | kubectl --context A apply -f -
   ```

   The join token in it is valid for one hour. If the broker does not start in that
   time, run the second command again.

4. **Install the chart**, with the values [above](#a-cell) in `cell-a.yaml`. The
   pods wait until cert-manager has filled their Secrets.

   ```sh
   helm --kube-context A install ectobase deploy/helm/ectobase -n ectobase-system -f cell-a.yaml
   kubectl --context A -n ectobase-system wait certificate --all --for=condition=Ready --timeout=2m
   kubectl --context A -n ectobase-system rollout status deployment/ectobase-apiserver
   ```

5. **Get a certificate as a cell admin** and [create the cell's
   configuration](#a-cell) with it. Without a configuration the cell takes no work.

   ```sh
   kubectl --context A apply -f - <<EOF
   apiVersion: cert-manager.io/v1
   kind: Certificate
   metadata: {name: ectobase-cell-admin, namespace: ectobase-system}
   spec:
     secretName: ectobase-cell-admin
     commonName: alice
     subject: {organizations: ["ectobase:cell-admins"]}
     usages: [digital signature, client auth]
     duration: 24h
     privateKey: {algorithm: ECDSA, size: 256, rotationPolicy: Always}
     issuerRef: {kind: Issuer, name: ectobase-cell-ca-a}
   EOF
   kubectl --context A -n ectobase-system wait certificate/ectobase-cell-admin --for=condition=Ready
   for f in ca.crt tls.crt tls.key; do
     (umask 077; kubectl --context A -n ectobase-system get secret ectobase-cell-admin -o go-template="{{index .data \"$f\" | base64decode}}" > admin-$f)
   done
   kubectl --server https://<node IP>:30443 --certificate-authority admin-ca.crt \
     --client-certificate admin-tls.crt --client-key admin-tls.key apply -f configuration.yaml
   ```

   When you are done, delete the `Certificate`, its Secret and the files. The
   certificate itself is valid until it runs out.

6. **See it take work**, once its hosts have their [plugins](#a-hosts-plugins) and
   are Ready:

   ```sh
   kubectl --context C wait computecell/cell-a --for=condition=SchedulingReady --timeout=10m
   kubectl --context C wait computecell/cell-a --for=condition=Trusted --timeout=10m
   ```

   If it does not, its conditions say what is missing.

A **new host** is an entry in `cell.hosts` and an upgrade; its certificates come with
it. For providers that serve the cell directly go on with [Adding a cell that
providers serve directly](#adding-a-cell-that-providers-serve-directly).

### A certificate that the chart does not make

For a cell admin use the `Certificate` of step 5 above. For monitoring or support, who
only read, use the same one with the group `ectobase:cell-viewers`, a name and a
`secretName` of your choice, and no `duration`: cert-manager then renews it. A
provider's comes [from central](#the-providers-ca).

Whoever may create a `Certificate` in this namespace can make itself a cell admin.
Give that right to the cell's operators only.

### A new key for the cell's CA

A routine renewal keeps the key and needs nothing. To change the key, give the cell
a second CA. Each step is a change of the values and an upgrade:

| | `cell.ca` | What happens |
|---|---|---|
| 1 | `names: [a, b]`, `signer: a` | cert-manager makes the second CA. Wait until `Certificate` `ectobase-cell-ca-b` is Ready, then **upgrade again** with the same values: the chart now writes both CAs into the ConfigMap `ectobase-cell-ca`, and every process of the cell restarts and trusts both |
| 2 | `names: [a, b]`, `signer: b` | once all of step 1 runs, and every other cell and provider has both: cert-manager issues every certificate anew, from b |
| 3 | `names: [b]`, `signer: b` | the next day, when every `Certificate` is Ready: a goes, and every process restarts once more. Delete the Secret `ectobase-cell-ca-a` |

The broker tells central of both CAs, and the cell stays `Trusted` through all steps. The
render fails for step 2 before the ConfigMap has both CAs, and until every connected
cell has b: then `everywhere` in the ConfigMap `ectobase-central-trust` has reached the
number that b has in its `cas.json`, mostly within a minute. It fails for step 3 while a
Secret of the chart still has a certificate of a. The providers take both CAs from the
ComputeCell. The chart cannot see certificates that you requested yourself: they need
`ectobase-cell-ca-b` as their issuer before step 3. The chart reads the cluster for all
this, so these upgrades need `helm upgrade`; the output of `helm template` never has the
ConfigMap.

If a CA's key was stolen, go to `names: [b]`, `signer: b` at once. The cell's
processes do not reach the cell-apiserver until all have restarted with a certificate
of b. The VMs run on.

### The providers' CA

A provider that [serves cells directly](#a-provider-that-serves-cells-directly) has
one certificate for all of them, from a CA in central. Every cell gets that CA by
itself: the controller manager puts it, with the CAs of all cells, into the ConfigMap
`ectobase-trust` in `ectobase-cells`, and the broker of each cell copies that into the
ConfigMap `ectobase-central-trust` beside the cell-apiserver, within ten seconds. The
kubelet then takes 1 to 1.5 minutes to show it to the cell-apiserver, the first time
too; nothing restarts. So a new cell refuses every provider for up to two minutes after
it has joined, and so does every cell with a provider of a CA that is new. A cell that
does not reach central goes on with the copy it has.

**With cert-manager** (`certManager.enabled` of central's release) the chart makes the
CA in `ectobase-providers`, and the `Issuer` `ectobase-provider-ca`. A provider's
certificate is then:

```yaml
apiVersion: cert-manager.io/v1
kind: Certificate
metadata: {name: ceph-a-cells, namespace: ectobase-providers}
spec:
  secretName: ceph-a-cells
  commonName: system:provider:volumepool/ceph-a   # or system:provider:<plugin>
  subject: {organizations: ["ectobase:cell-providers"]}
  usages: [digital signature, client auth]
  privateKey: {algorithm: ECDSA, size: 256, rotationPolicy: Always}
  revisionHistoryLimit: 2   # keeps the one before, to take it back
  issuerRef: {kind: Issuer, name: ectobase-provider-ca}
```

A name has at most 64 characters, so a pool's has at most 37.

**With a PKI of your own** put the CA's certificate as `tls.crt` into the Secret
`ectobase-provider-ca-a` in `ectobase-providers`, or `-<name>` for each of
`providerCA.names`. The key can stay out. It is the only kind of Secret that a
component of ectobase reads through the API: the controller manager may get exactly
these.

Whoever may read the CA's Secret, or create a `Certificate` in `ectobase-providers`, can
be any provider in every cell. Give that to operators only.

### Taking back a provider's certificate

If a provider's key was stolen, or the provider is gone for good. Its certificate is
good in every cell, so each cell has to refuse it:

1. Keep the certificate from the provider's Secret (`tls.crt`). With cert-manager keep also
   each that the `CertificateRequest`s of its `Certificate` have in `status.certificate`
   and that has not expired.
2. See to it that no new one is of use to anybody else. A provider that goes on gets a new
   key: `cmctl renew <certificate> -n ectobase-providers`, or a new Secret with a PKI of
   your own. Bring it to the provider and wait ten minutes, until it uses the new one.
   For a provider that is gone, delete the `Certificate` and then its Secret, or
   cert-manager issues the next one.
3. In each cell, as a cell admin, for each certificate that you kept:
   `hack/cell-retire-credential.sh <old-cert.pem> "<reason>"`. It creates the
   `RevokedHostCredential` and waits until every ready replica of the cell-apiserver
   refuses the certificate.
4. If the key was stolen, restart the cell-apiserver: `kubectl -n ectobase-system rollout
   restart deployment ectobase-apiserver`. A watch that was open goes on otherwise,
   for as long as its holder asked for, and shows the grants of that provider, those of
   a pool with the volumes' credentials.

A cell that you cannot reach admits the certificate until you have done step 3 there.
If the CA's own key was stolen, change [the CA](#a-new-key-for-the-providers-ca).

### A new key for the providers' CA

A renewal keeps the key and needs nothing. For a new key, each step is a change of
the values of central's release and an upgrade:

| | `providerCA` | What happens |
|---|---|---|
| 1 | `names: [a, b]`, `signer: a` | cert-manager makes the second CA, and every cell gets both |
| 2 | `names: [a, b]`, `signer: b` | once every cell has b: new certificates are of b. Have all issued anew: `cmctl renew --all -n ectobase-providers` |
| 3 | `names: [b]`, `signer: b` | when every `Certificate` there is Ready: every cell drops a. Delete the Secret `ectobase-provider-ca-a` |

The render fails for step 2 until each ComputeCell's `status.trustConfirmed` has
reached the number b came with. That waits for a cell that is cut off too, because a
provider reaches that cell without central. A cell that is revoked, or Retired and
empty, does not count. It fails for step 3 while a Secret in `ectobase-providers` has a
certificate of a. With a PKI of your own look at `trustConfirmed` yourself: the number
is in `cas.json` of `ectobase-trust`.

If a's key was stolen, go to `names: [b]`, `signer: b` in two upgrades: first both
names with signer a, then only b. A cell that is cut off admits a until it is back.

### Trusted

A cell takes no new Machine before its ComputeCell is `Trusted`. The broker publishes the
address and the CAs from the kubeconfig that it uses itself (`status.endpoint`; the
address is `cell.server`), and central adds the CAs to the bundle. Once every connected
cell has confirmed that bundle (`status.trustConfirmed`), the cell is `Trusted`, mostly
within a minute after it has joined. The message says what it waits for:

| Message | What to do |
|---|---|
| `cell-b has published no CA` | the broker's log says why: `cell.server` is not `https://<host>:<port>`, or the cell's CAs cannot be read |
| `waiting for cell-b to confirm trust bundle N` in cell-b itself | the broker's log: it cannot read central's ConfigMap `ectobase-trust`, or the cell's `ectobase-central-trust` is missing |
| `waiting for cell-c to confirm trust bundle N` | the same in cell-c. A cell that central takes for disconnected is not waited for, nor one that is revoked, or Retired and empty |

A new cell makes no other cell wait, nor does one that changes its CA by the
[steps above](#a-new-key-for-the-cells-ca). A cell that comes back after it was cut off
is `Trusted` again when it has the CAs that came meanwhile. VMs that run are not
touched by any of this.

### Release statements

A storage backend that cannot end a client by itself (Ceph) moves a volume to
another host only once the host before let go of it: its volume plugin says so
in a statement, signed with [its certificate](#a-cell). Mount that certificate and
its key into the plugin alone, never into the computelet or the broker, which
only carry the statement. Whoever has the key can say of any volume on that
host that it is flushed and gone.

The backend takes a statement only from the cell that its own record binds the
volume to, by the CA that this cell publishes on its ComputeCell. A provider
[finds it there](#a-provider-that-serves-cells-directly), also for a cell that it
does not serve directly, and a new one counts at once. While a cell changes its
CA's key it publishes both, until every plugin has its new certificate. Of a cell
without a CA of its own, or a revoked one, no statement counts: no volume on its hosts
is released, and each move waits for a Fence.

A plugin that signs statements keeps on its host what it staged since the host
started. In a new boot it begins empty, so a new host needs no step for it, and a
volume from before a restart is never called clean. If its state is lost while the
host runs, it serves nothing until the host restarts
([operations.md](operations.md#a-plugin-that-lost-its-state)).

A live migration does not wait without end: its guest is paused. If the source's
host has not let go of a volume within `--handover-deadline` of
`ectobase-volumeprovider` (5s), or says that acknowledged writes may be missing,
the provider fences the source's epochs and then connects the target. The guest's memory
is dropped then, and the VM starts from its volumes at the target. The
deadline only sets how long the guest may stay paused; the target is never
connected before the source is released or fenced. A provider that restarts in
that time starts the deadline again, so the pause can then exceed it. An offline move,
which has no paused guest, waits for a source that says nothing ([A Machine that waits for
its last host to let go](operations.md#a-machine-that-waits-for-its-last-host-to-let-go)).
If the source says that acknowledged writes may be missing, its epoch is fenced as well,
and the VM starts from its volumes ([A host that is not sure of the last
writes](operations.md#a-host-that-is-not-sure-of-the-last-writes)).

### The cell's processes

A cell runs three controller processes, each its own Deployment under its
own certificate (cell-controllers spec §5.1), each reaching only the
cell-apiserver through `<release>-cell-kubeconfig` with its own Secret
mounted at `/etc/ectobase/cell`:

| Process | Deployment | Identity | Does | Election Lease |
|---|---|---|---|---|
| broker | `<release>-broker` | `ectobase:cell-broker` | registration, heartbeat, delivery, reflection, capacity, health | `ectobase-broker.ectobase.dev` |
| cell scheduler | `<release>-cell-scheduler` | `ectobase:cell-scheduler` | the host scheduler and the binding controller | `ectobase-cell-scheduler.ectobase.dev` |
| cell controller manager | `<release>-cell-controller-manager` | `ectobase:cell-controller-manager` | the hostwatch (host loss, recovery requests, the release of a deleted Host's copies, the drain), the lifecycle of delegated Machines, and the mark on their grants that no provider serves (below) | `ectobase-cell-controller-manager.ectobase.dev` |

The cell's permission matrix and field ownership (spec §5.3, §5.4) give
each identity only its own writes: the broker delivers copies unbound and
never binds; only the cell scheduler binds (spec.hostRef, the host label,
`HostScheduled`). With the binding of an instance copy, and with the host label
of a volume grant's copy, it puts on the computelet's finalizer: from then on
the copy goes only once that host let go of it, also if it never took it. Only
the cell controller manager declares a host Lost, asks for recovery with reason
`HostLost` or migration with reason `Drain`, and releases the holds of a deleted
Host's copies. The hold on a network grant is the exception: it stays until the
host is cut off
([A deleted host that never let go of an interface](operations.md#a-deleted-host-that-never-let-go-of-an-interface)).

Of a delegated Machine the broker delivers the copy of its assignment and
of the assignment's grants, and writes `status.delegation.phase`. The cell
controller manager writes the cell's record beside it
(`status.execution`), and alone makes and deletes the executions, their
grants and the cell's Fences. The scheduler places executions, never an
assignment. A provider answers for the grants and the Fence entries of its
own pool or plugin. The order of these steps is checked for every writer, a
cell admin included: an epoch follows only once the one before was released and
nothing of it is left, or once its Fence is Complete.

The cell takes a delegated Machine to its next epoch by itself, also while
central is away. How the old epoch ends depends on its host alone:

- **The host is alive** (the VM terminated for good, a backend answered with
  another binding or a later epoch, or the host is drained): the cell releases
  the epoch. It deletes the execution and its grants, and the next execution
  starts once the host let go of all of it. Nothing is cut off, and no time ends
  the wait. The release is final from the moment `status.execution.release` is
  set on the copy.
- **The host is alive, and let go of a volume without knowing whether every write
  arrived**: the cell cuts that epoch off (a Fence with the reason
  `ReleaseUnsure`), and the VM starts from its volumes. The cell's API accepts that only
  if the storage provider has recorded the host's word on a grant of exactly that epoch,
  or if the guest of that epoch has left for another cell.
- **The host is alive, the guest left it live, and it says nothing of a volume**: it is cut
  off 5 seconds later, as the guest stands still. Inside a cell the provider does that at the
  target's request, and the cell neither makes a Fence nor waits. If the guest went to
  another cell, the source's cell makes the Fence (`ReleaseUnsure`). It waits without
  a limit for an interface.
- **The host is Lost**, also while it still has to let go of a released epoch:
  the storage and network backends cut the old epoch off (the cell's Fence with the
  reason `HostLost`), and the next execution starts then.

This guarantees that only one execution can write the volumes and has the
network. It does not guarantee that only one VM runs: a lost host may run the old
one until somebody reaches it. While the Machine waits, the assignment says why
in the condition `LocalRecovery=False`, in the cell and in central:

| Reason | What it waits for |
|---|---|
| `HostsLost` | more than one host, and more than half of the cell's, are lost or do not renew their Leases. It goes on when hosts come back, or on [an operator's word](operations.md#many-hosts-lost-at-once). Central holds the recovery of its own Machines back for the same reason |
| `AwaitingOperator` | the Machine is to leave a drained host, and cannot by itself: it may only move live, which is refused, or its guest stands still. The message says which |
| `NoPlaceInCell` | no other host of the cell takes the Machine, which is to leave a drained host. Its VM runs on, and the cell tries again. The message has the cell scheduler's reasons, or says that most of the cell's hosts are lost |
| `Stopping` | the guest, on a host that is drained, has not stopped yet |
| `Releasing` | the host has not let go yet of what the message names |
| `InUse` | a backend still has another holder of the volume or interface, which neither let go nor was cut off |
| `DelegationEnded` | an operator, who orders the Machine's recovery: a backend has ended the cell's right to a volume or interface, and central knows nothing of that |
| `WaitingForFence` | the enforcers in the message have not cut the old epoch off yet |
| `WaitingForGrants` | a volume or interface the Machine had is not Ready in the cell |

`LocalRecovery=True` waits for nothing. It says that the VM started again from its volumes
and may miss its last writes: `ReleaseUnsure` after an epoch whose host was not sure of
them, `MemoryDropped` after a live migration that ended without the guest's memory. It
stays until the next epoch.

What to do about `Stopping`, `Releasing`, `InUse` and `DelegationEnded` is in
[A delegated Machine that waits in its cell](operations.md#a-delegated-machine-that-waits-in-its-cell).

**A cell without room gives the Machine back.** That is for a Machine that does not run:
at its first start, or once its lost host is cut off. The cell looks at all its hosts
once. A host's room for local ephemeral disks shows only when it is asked for one: if it
refuses, the cell tries the next. If no healthy one takes the execution, the cell deletes
that, says so in `status.execution.release` (reason `NoRoom`), and never starts the
Machine by itself again, whatever becomes free. Only central looks for a place from then on: it ends the
range, without a Fence, and places the Machine like a new one. (If the last host that
refused it is lost before the providers let go of its grants, the cell cuts that host off
first, and central waits for this as well.) A cell that gave it back
is chosen again only if no other one fits, and among those the first to have done so. If
no cell has room, the Machine waits in central, and starts as soon as one reports some.
A VM that runs is never given back: see the drain below.

A host that is not healthy does not count, whatever fails there and on however many
hosts. That is one that does not renew its Lease, is `Lost`, drained, not `Ready` or
quarantined, has no usable allocation record, or still lets go of something after a loss.
For a Machine that needs them, it is also one on which a volume plugin, a network plugin
or a provider fails. So a short outage of one of these can move a VM that is about to
start to another cell. It touches none that runs. After a start of the cell's scheduler,
the word waits until each host had the time of one Lease to renew it. After a
[restore of the cell's etcd](operations.md#restoring-a-cells-etcd) it waits until that
procedure is over: before, the cell does not know that the Machine never ran there.

While central is away, a Machine that was given back waits for central. That is the case
if a host is lost, and the healthy ones that are left are full, or a provider or plugin
is out at that moment.

Central goes by the same hosts: what a cell reports as its room, its network plugins and
its providers (`status.servingProviders`) is that of healthy ones. It cannot see all of
it, for example not that a volume plugin fails. If every cell in which it sees room gave
the Machine back, it asks them all once more, and then backs off before each further
round, by the `--advance-backoff` and `--max-advance-backoff` of a Machine that keeps
getting lost (10 seconds, doubled up to 5 minutes). The Machine says so in
`Recovery=False/BackingOff`. Room that appears meanwhile is used only when that wait
ends, so at most 5 minutes later.

An assignment has 1000 epochs. From 900 on it
says `LocalEpochsLow`, and at the last one the cell no longer moves the
Machine: a move by central gives it a new range.

A drain of a host (`spec.drain`) moves its delegated Machines inside the
cell. The next execution is made first and only holds a place on another host. Once it
has one, the VM goes there.

It goes live if its class, its volumes, its networks and its host allow that, by the
same rules as for a migration that central runs, and while it is running. The next
execution is then a `MigrationTarget`, on a host of the same migration group, and the
copy says in `status.execution.migration` how far the move is. The word of the old
host decides: once it reports that the guest has left, the epoch of the target is the
current one, and only then its grants become Active. If the move is given up, its
epoch stays used (`status.execution.lastEpoch`). If the old host is lost before it
said anything, its epoch is cut off like any other, and the VM starts anew. It does so
too if the VM ended on the old host, say as that was restarted, and the host cannot say
whether the guest had left: the host asks for the recovery (`RecoveryRequested=True`,
reason `Terminated`; the message says it) and lets go of the epoch. A VM that is to be off
does the same, so that it keeps no place on the new host. What it says later
changes nothing, and the target is never promoted. In a move to another cell, central
then asks the backend of the first disk, which gives the Machine either to the other cell
or to nobody, and in that case the VM starts anew. After two
transfers that failed, or if no host can receive the guest, the VM moves offline if
its class allows that.

Offline, the VM is powered off, its epoch is released when the host reports that the
guest has stopped, and the VM starts at the place that was held for it. A guest may
take as long as it needs, and nothing is cut off.

A Machine that finds no place runs on where it is and says
`NoPlaceInCell`. After 30 s the cell tries again. If the host of the place is lost,
the place is given up at once, however long that host stays away: it has nothing of
the VM yet.
`--drain-concurrency` of `ectobase-cell-controller-manager` (default 1) is how
many Machines of the cell are on their way at once. Two drained hosts of a cell share
it. Until the epoch is released, ending the drain powers the VM on again. A host
drained for good shows `Drained=True`.

While an assignment says `NoPlaceInCell`, it also has `MigrationRequested=True`
with that reason, and the broker reports it. Central then moves the Machine to
another cell. An instance of role `Reservation` holds the place there first, while the
VM runs on. It never runs itself. Once it has a host, the VM goes there: live if the same rules as for any migration allow
that, otherwise offline.

Live, central prepares the next range for the other cell at every backend, beside the
one that is valid, and then tells the old cell where the guest goes. From then on the
move ends without central. The old cell gives the Machine up on its own copy before its
host sends the guest (`status.execution.handover`). The other cell has the Machine once
the backend of its first volume made the new range the valid one. It does that in one
write, when it promotes the guest that arrived, and only after the old host let go or
was cut off. If the guest stayed, the old cell goes on.

If the two cells cannot settle it, central does: a cell or a host of the move is lost
after the guest was sent, or the other cell says that it has no guest. As in any loss of
a cell, an operator first confirms that nothing of it runs any more; while the move is on
its way, `Migration` says so. Central's Fence then goes to the backend of that first
volume alone. Either it ends both ranges, and the VM starts anew at an epoch above them,
or the other cell was first. Then the backend refuses the Fence, and the Machine is that
cell's. While a VM is sent, its old cell cannot recover it by itself.

`status.responsible` says who has the Machine: on the Machine `central` or the cell, on
an assignment its cell. `name` is empty while the Machine changes hands, and `movingTo`
is the cell it goes to. It is for people to read, and nothing is decided by it. A cell
that is cut off shows what it knew last.

Offline, the VM stops, its cell and the backends let go of everything, and the Machine
gets its next range in the other cell. The first run there takes over the room that was
held.

Without central no such move starts, and the VM runs on. If central goes away once the
VM was told to stop for an offline move, the VM stays off until central is back
([Operations](operations.md#a-planned-move)). The cell goes on trying itself: if it finds
a place before its epoch is released, it uses that, and central gives its attempt up.

The cell and central count their moves apart. Up to `--drain-concurrency` Machines
move inside the cell, and at the same time up to `--drain-concurrency` of
`ectobase-controller-manager` leave it for other cells.

When a volume or an interface is taken from such a Machine, or the Machine
from the cell, the broker keeps the copy of its grant until the assignment
no longer names it, the record has no entry of it and no execution's grant
refers to it. Central's grant, and with it the claim at the backend, is held
as long (`runtime.ectobase.dev/broker`). In central the assignment shows the
current execution: its epoch and host, its state, and the conditions
`LocalEpochsAvailable` and `LocalRecovery`. While a provider refuses that execution's
host a volume, it shows `VolumesAuthorized=False` as well, and so does the Machine.

All Leases are in the cell's `ectobase-election`, which is the only
namespace the cell admits them in: each binary refuses another
`--leader-election-namespace`, and the two new ones refuse
`--leader-elect=false` (two replicas without election would both bind).
`replicas` (`cellScheduler.replicas`, `cellControllerManager.replicas`, 1
by default) adds standbys; a standby is Ready (it has no progress to
report). The pods stop within 30 s (`terminationGracePeriodSeconds`; the
processes shut down within 15 s and hand their lead back). The chart
renders no PodDisruptionBudget: with one replica `minAvailable: 1` would
block every node drain.

The flags of both (`cellScheduler.flags`, `cellControllerManager.flags`;
the chart sets `--cell-kubeconfig`):

| Flag | Default | |
|---|---|---|
| `--cell-kubeconfig` | `/etc/ectobase/cell-kubeconfig/kubeconfig` | the cell-apiserver, with the process's certificate |
| `--lease-namespace` | `ectobase-system` | the hosts' Leases |
| `--leader-elect` | `true` | must stay true |
| `--leader-election-namespace` | `ectobase-election` | must stay `ectobase-election` |
| `--progress-stall-bound` | `2m` | how long one reconcile may run before the progress Lease stops being renewed |
| `--drain-concurrency` | `1` | controller manager only: how many delegated Machines of the cell leave a drained host at once. The drained hosts of a cell share it |
| `--cell-api-qps`, `--cell-api-burst` | scheduler `100`, `200`; controller manager `50`, `100` | the client-side rate limit of the process's cell-apiserver clients; a placement costs the scheduler about 8 requests |
| `--metrics-bind-address`, `--health-probe-bind-address` | `:8080`, `:8081` | |

The cell scheduler binds each instance copy that central placed on the
cell (`spec.cellRef`) to any of the cell's Hosts: hosts carry no pool or
cell label, and how a cell groups its hosts is its own.

**Leadership fencing tokens.** When the cell scheduler or the cell
controller manager wins its election, it records its tenure: the election
Lease's UID, holder identity (the host name and a UUID, new for each
process) and `leaseTransitions`. Every write it sends afterwards carries
that tenure in the `Ectobase-Fencing-Token` header, except writes to its
Leases. The cell-apiserver reads the role's election Lease from etcd and
admits the write only if the Lease still records the same UID, holder and
transitions, and this cell-apiserver saw the Lease written (renewed,
taken, created) within its duration, by its own clock: it reads both
election Leases every second. The holder's `renewTime` is compared for
change only, never with a clock. A tenure not seen renewed in time is
answered 429 and retried; a replica that just started waits for the next
renewal (at most 2 s). A tenure that is not the Lease's is answered
403 with the reason (`missing fencing token`, `malformed
fencing token`, `stale fencing token: …`). A process sends no such write
before it leads, and it exits as soon as its election Lease shows another
tenure (another holder, a re-acquisition, a deleted or recreated Lease).
The pod then restarts as a standby. The token is checked when a write is
admitted, not when it commits, and capacity does not depend on it.
No clock skew, the holder's or the server's, decides a tenure. A cell admin's writes
need no token, and the header is ignored on them. Deleting an election
Lease by hand ends the current tenure: its holder exits and a new
election follows.

**Progress Leases.** The leading cell scheduler and cell controller
manager each renew a progress Lease, `ectobase-cell-scheduler-progress`
and `ectobase-cell-controller-manager-progress`, every 5 s for 20 s, held
as their election identity, but only while their caches are synced and no
reconcile has run longer than `--progress-stall-bound`. Idle is progress.
A leader stalled for the bound plus the Lease's duration exits, so a
standby takes over (the pod restarts). Their readiness check `progress`
fails while the leader has not renewed within the Lease's duration. A
fresh progress Lease is evidence of liveness and progress, not of correct
reconciliation.

**The two readiness conditions.** The broker writes, into its
`ComputeCell`'s status, `SchedulingReady` (True: the cell scheduler's
election and progress Leases are fresh and at least one host is
schedulable: Ready, its Lease live, not Lost or draining, and
its allocation record not quarantined (by its journal or inventory, say); else `SchedulerUnavailable`, `SchedulerStalled`,
`CellConfigurationMissing` or `NoEligibleHosts`) and
`RecoveryControllerReady` (True: the cell controller manager's are fresh;
else `ControllerManagerUnavailable` or `ControllerManagerStalled`). Fresh
means renewed as the broker saw it, by the election Lease's holder for a
progress Lease: a Lease the broker only found at its start, or one handed
back without a holder, is not. Central places nothing while
`SchedulingReady` is False; `RecoveryControllerReady` is reported for
operators and does not gate placement. Guests on the cell's hosts run on
while either process is down.

## Central requirements

Central's kube-apiserver must run with `--requestheader-uid-headers=X-Remote-Uid`
(kube-apiserver 1.33 or later). It then publishes the header in
`kube-system/extension-apiserver-authentication`, and the aggregated
ectobase apiserver reads each user's UID from it. A provider is pinned to
its ServiceAccount's UID, so its request without a UID is denied. On kubeadm (and kind) set it with a
`ClusterConfiguration` patch, as `hack/kind-central.yaml` does:

```yaml
kind: ClusterConfiguration
apiServer:
  extraArgs:
    requestheader-uid-headers: X-Remote-Uid
```

Check it with `kubectl -n kube-system get configmap
extension-apiserver-authentication -o
jsonpath='{.data.requestheader-uid-headers}'`, which should print
`["X-Remote-Uid"]`.

A cell joins with a bootstrap token and gets a client certificate. For that
central's kube-apiserver needs `--enable-bootstrap-token-auth`, and its
kube-controller-manager signs for `kubernetes.io/kube-apiserver-client`. kubeadm and
kind have both. The certificates are valid for what
`--cluster-signing-duration` says: one year by default.

**The cells' group is reserved.** The chart binds the cells' ClusterRole
`<release>-cell` once, to the group `ectobase:cells`, and central treats
every member of that group as a cell: it serves a member only if its name is
`ectobase:cell:<cell>:<UID>:<number>`, with the UID and the
`spec.credentialGeneration` that the ComputeCell has now. It denies every other
member. Nothing but the certificates of the cells may carry that group:

- nobody approves a request for a certificate with `O=ectobase:cells` by hand,
  unless it was made with `cell-join.sh --approve-by-hand`. The controller
  manager approves the others, after it has checked them;
- no authenticator (OIDC claim mapping, an authentication webhook) may map
  an identity to it;
- an operator who impersonates the group is denied by central. Use
  `system:masters` or a named identity instead.

Whoever may approve requests for certificates of that signer can become anybody
in central, a cell and an administrator alike. Give that right to administrators only.

## Cells

A cell is registered in central as a `ComputeCell`, central's unit of
compute placement: central selects a cell, and the cell selects a host. It
is cluster-scoped and created by an operator:

```yaml
apiVersion: compute.ectobase.dev/v1alpha1
kind: ComputeCell
metadata:
  name: cell-a                # a DNS-1123 label, at most 58 characters, not "default"
  labels:                     # placement topology: what selectors match
    topology.ectobase.dev/zone: zone-a
spec:
  lifecycle: Active           # Active (default) | Cordoned | Draining | Retired
  revoked: false              # emergency revocation
  failureDomain: {zone: zone-a}
  hostRanges: [10.20.0.0/16]  # the storage addresses of its hosts; fixed at creation
```

`hostRanges` say which host addresses are the cell's to have fenced. When a
host or the whole cell is lost, central cuts off those of the addresses the
cell states that are in its ranges, less any that another host of the cell
which is not lost has too. It drops every other address, with the event
`ForeignHostAddressesNotFenced` on the Machine, so no cell can have another
cell's hosts cut off, or keep them from being cut off. List every network a
host reaches the storage and the fabric from, and no address that hosts share
(a bridge's, a NAT's). The prefixes are canonical, at most 64, and overlap no
other cell's; they cannot be changed, and a cell without them has no address
fenced. A cell created with ranges that contain an address a standing Fence of
another cell names is refused until that Fence is gone. A range proves that an
address is in the cell's administrative domain, not that the cell disclosed
every address through which an old writer reaches the storage. A provider that
serves the cell directly has its own copy of the ranges: see [A provider that
serves cells directly](#a-provider-that-serves-cells-directly).

The Fence of a lost host therefore says `hostExclusionRequired`. A provider
that cannot establish from the addresses that the host is cut off reports
`Failed`, and the recovery waits: the Machine's `Recovery` condition (in the
cell, the assignment's `LocalRecovery`) names the Fence, what is missing and
the way out. Once the host is off, rebooted or disconnected, an operator
annotates that Fence with the evidence:

```sh
kubectl -n <namespace> annotate fence <machine>.e<epoch> \
  runtime.ectobase.dev/host-exclusion-confirmed="powered off, ticket 4711"
```

On a Fence of central's that takes the RBAC verb `confirm-exclusion` on
`fences` in `runtime.ectobase.dev`, which a cluster admin has and no role of
the chart. On a cell's own Fence it takes a cell admin. No controller, broker
or provider can set it, and no Fence is created with it.

The cell's labels are its placement topology: a Machine's
`spec.cellSelector`, a grant's `status.allowedTopology` (its provider's) and
a VolumePool's `status.reachableFrom` select over them. Labels only filter;
they authorize nothing.

Central commits an instance and its grants to a cell by name and UID
(`spec.cellRef: {name, uid}`, set once, with the index label
`runtime.ectobase.dev/cell=<name>`). A cell reaches only
what names its cell's current UID: a cell deleted and created again under
the same name is another cell and inherits no assignment. A cell is
deleted only once it is Retired and empty (below).

How a cell groups its hosts is its own. There is no central `MachinePool`
any more (removed; hard cutover): recreate labs that had one.

**What central makes per cell.** The controller manager (its
CellReconciler) creates these objects for each `ComputeCell`, and deletes
them when it releases the cell:

- the heartbeat Lease `ectobase-cells/cell-<cell>`;
- the Role and RoleBinding `cell-<cell>-heartbeat`, which let the name in the cell's
  certificate `get`, `update` and `patch` that Lease only. RBAC does not tell the fields of a
  Lease apart, so the chart's admission policy `ectobase-cell-leases` lets a cell
  change no annotation, label, owner or finalizer of it: central keeps its own
  marks there, the cell's loss among them.

Each object carries the labels `compute.ectobase.dev/cell` and
`compute.ectobase.dev/cell-uid` and an ownerReference to its
`ComputeCell`. A cell recreated under the same name therefore gets new
objects, and the certificate of its predecessor names another UID and has no
rights. Kubernetes' garbage
collector deletes any object left behind once its `ComputeCell` is gone.
To make these objects, the controller manager holds the same rights in the
namespace (Kubernetes' escalation prevention), but no `escalate`,
`bind` or ClusterRoleBinding rights. It can renew any cell's heartbeat, and
it approves the cells' certificates, so treat it as a trusted central
component.

**Conditions.** The CellReconciler writes `Registered` (the cell is registered and
not revoked), `Connected` (the
heartbeat Lease is renewed by the registered `CellIdentity`; a cell's
Lease duration counts as at most `--cell-lease-duration-max`, 2m),
`HealthReported` (the broker's report advanced within
`--cell-health-deadline`, 100s), `Trusted` (every connected cell has the CA of this
one, and it has theirs: [below](#trusted)) and `Retired`. The broker writes
`SchedulingReady`, `ExecutionHealthy`, `RecoveryControllerReady` and
`CredentialRenewal`, and the cell's capacity report: `status.classes`
(allocatable and allocated per machine class), `status.networkProfiles`
(the plugin sets of its healthy hosts) and `status.servingProviders`, the providers
whose Lease in the cell it saw renewed and that are well on a healthy host. Central places on a cell only if it is
`Active`, not revoked, not `Lost`, and `Registered`, `Connected`,
`HealthReported`, `SchedulingReady` and `Trusted` are True; among those, by the
Machine's `cellSelector`, its grants' allowed topology, the network
profiles and the class's capacity, and for a delegated Machine by
`status.servingProviders`. A heartbeat expired for `--cell-grace`
(5m) makes central declare the cell lost: a loss marker on the heartbeat
Lease, which `Lost=True/HeartbeatLost` projects, naming the loss ID. The Lease
of a registered cell that shows no renewal by it, because another holder or none
is in it, counts as one that was last renewed when central first saw it like that,
for `--cell-lease-duration-max`. Only
the operator's readmission clears it, and nothing placed on a Lost cell is
recovered before the operator confirms its exclusion ([Execution
authority and a cell's loss](#execution-authority-and-a-cells-loss)).

**Lifecycle and retirement.** `spec.lifecycle` is the operator's:
`Active ↔ Cordoned ↔ Draining → Retired`. A new cell starts `Active` or
`Cordoned`.

- **Cordoned** and **Draining** place nothing new. Draining is where the
  operator migrates or deletes the cell's Machines. The broker keeps its
  full scope to reflect and clean up.
- **Retired** is admitted from Draining. The CellReconciler then checks
  that no instance or grant names the cell and sets `Retired=True/Empty`
  (`NotEmpty` while some remain). Until it is empty, the cell may go back
  to Draining; once `Retired=True`, Retired is final and the cell is
  denied.
- **Deletion.** `kubectl delete computecell <cell>` waits on the finalizer
  `compute.ectobase.dev/cell-protection` until the cell is Retired and
  empty (`Retired=False/DeletionWaits` meanwhile). The CellReconciler then
  deletes the cell's objects and releases it.

**Emergency revocation.** `kubectl patch computecell <cell> --type=merge -p
'{"spec":{"revoked":true}}'` denies the cell at once and closes
its open watches. It gets no further certificate. The cell is `Registered=False/Revoked` and placement
stops. Nothing is cleaned up for you: the operator removes or moves what
ran there. The heartbeat goes on, as its Lease is not part of ectobase's API, so
the cell does not become Lost by this alone. For a cell that somebody has taken
over, see [Shutting out a cell that somebody has taken
over](operations.md#shutting-out-a-cell-that-somebody-has-taken-over).

**Registration.** The cell's broker creates the cell-local `CellIdentity`
`local` and records its UID in the
`ComputeCell`'s `status.registration` (a compare-and-swap). A cell whose
identity no longer matches reports `IdentityConflict` on its
`CellIdentity` and stops ([below](#the-broker-and-its-credentials)). That
happens to a cell restored from another cell's etcd, pointed at another
or pointed at another central.

**Resetting a registration** (`status.registration: null`) stops the cell
that held it: its broker now finds central empty while it holds a
confirmed identity, which is a conflict (fail closed, never a silent
re-registration). To bring the same cell back, delete its local
`CellIdentity` and restart its broker:

```
kubectl patch computecell <cell> --subresource=status --type=merge \
  -p '{"status":{"registration":null}}'                        # central
kubectl --kubeconfig <cell admin> delete cellidentity local    # the cell
kubectl -n ectobase-system rollout restart deployment/ectobase-broker   # the cell's cluster
```

The broker then registers again under a new identity.

## The broker and its credentials

Each cell runs one broker, `<release>-broker`, in the Kubernetes the cell
runs in. In central it is the cell, with a client certificate of the user
`ectobase:cell:<cell>:<UID>:<number>` in the group `ectobase:cells`: the UID is that
of the ComputeCell, the number its `spec.credentialGeneration` (0 at first).
Brokers no longer run in central: `brokerAccess` and `brokers` fail the render, and so
do the values of the earlier credentials, `credentialAgent` and `cell.central`.

**A cell joins central** in one command, once its ComputeCell exists:

```
KUBECONFIG=<central> hack/cell-join.sh <cell> |
  kubectl --context <the cell's Kubernetes> apply -f -
```

The script makes a bootstrap token in central, valid for one hour, and prints the Secret
`ectobase-cell-central`: central's address and CA, the name for the certificate, and the
token. `--server` gives the address if the cell reaches central by another one than the
operator, `--namespace` the namespace of the cell's chart. The chart may be installed
before or after: the broker waits for the Secret, alive and not ready.

The broker makes a key and asks central for the certificate with a
CertificateSigningRequest. Central's controller manager approves it if

- the token was made for this cell, or the request comes with the cell's own certificate;
- the ComputeCell has this UID and number and is not revoked;
- the certificate has this name, the group `ectobase:cells` and nothing else: no other
  name, and no usage but `digital signature` and `client auth`.

It denies everything else that a cell asks for, with the reason on the request, and leaves
the requests of others alone. kube-controller-manager signs. The broker writes certificate
and key into the same Secret, and renews the certificate by itself with 10 to 30 percent of
its life left: after 8 to 11 months of a year. It does not need the bootstrap token any more. A
new broker pod starts with the certificate in the Secret.

With `--approve-by-hand` the token alone gets no certificate: an administrator of central
looks at the request (`kubectl get csr`) and approves it (`kubectl certificate approve`).
The renewals are approved without them.

A cell can read the requests of other cells: they contain names, UIDs and public keys, no
secret. The kubelets of a Kubernetes cluster can do the same.

**A cell joins again** when its certificate has expired, when its key may be stolen, or
when the Kubernetes that it runs in was set up anew:

```
kubectl patch computecell <cell> --type=merge -p '{"spec":{"credentialGeneration":1}}'   # one more than it has
KUBECONFIG=<central> hack/cell-join.sh <cell> | kubectl --context <the cell's Kubernetes> apply -f -
```

With the higher number the certificate that the cell has loses its rights: in Ectobase's API
at once, on the heartbeat Lease within seconds. The number can never be lowered. If nothing
was stolen, leave out the first command: then the cell goes on with its certificate until it
has the new one. The registration stays in both cases, and the cell's Machines run on. The
cell has to be back within `--cell-grace`, or it becomes Lost. A second cell
with the same Secret is refused: its `CellIdentity` is another one ([Registration](#cells)).

If central moved or has a new CA, run the script again too: the broker starts again with the
new address or CA. If central's CA *for clients* was replaced, delete the Secret in the cell
first, because central does not know the old certificate any more.

The broker's flags (`broker.flags`; the chart sets the first two):

| Flag | Default | |
|---|---|---|
| `--cell` | `cell.name` | the cell's ComputeCell; central's cache selects `runtime.ectobase.dev/cell=<cell>` |
| `--cell-kubeconfig` | `/etc/ectobase/cell-kubeconfig/kubeconfig` | the cell-apiserver, with `cell.brokerSecret` |
| `--heartbeat-duration` | `40s` | the heartbeat Lease's duration, at most 2m (the longest central trusts); renewed every quarter of it |
| `--health-interval`, `--health-jitter` | `30s`, `10s` | how often the health report is written when nothing changed; their sum must stay below central's health deadline (100s) |
| `--cell-api-qps`, `--cell-api-burst`, `--central-api-qps`, `--central-api-burst` | `50`, `100`, `50`, `100` | the client-side rate limits of the broker's clients of its cell and of central |

`--pool`, `--pools`, `--pool-lease-duration`, `--pool-lease-namespace`,
`--central-kubeconfig`, `--central-credential-status` and `--host-grace` were removed
and are refused by name (the last one is in the cell's `CellConfiguration`; the chart also
refuses `broker.flags.host-grace`).

The broker does not take a Secret that names no CA, or another cell than `--cell`.

**Central's endpoint is pinned.** At its first registration the broker
records central in its `CellIdentity`'s `spec.central`: the normalized
server URL and the trust anchors of the configured CA bundle (the SHA-256
of each CA's SubjectPublicKeyInfo). `spec.central` is immutable. The
pinned set the broker checks is `status.trustAnchors`, which it rolls
forward to the configured bundle's anchors only after a pass that
verified the cell is still Registered. A different server, or a bundle
that shares no anchor with the pinned set, is an identity conflict.

- **Rotating central's CA** works by overlap: put the old and the new CA
  into `ca.crt` of the Secret `ectobase-cell-central`, wait until every cell's `CellIdentity`
  shows both anchors in `status.trustAnchors`, then replace the bundle
  with the new CA alone.
- **Moving a cell to another central**, or re-pinning after a disjoint
  bundle: delete its `CellIdentity` and reset the registration (above).
- **Hard cutover:** a `CellIdentity` written before trust anchors existed
  (`spec.central.caSHA256`) is not read any more. Delete it, reset its
  cell's registration and restart the broker.

**A lost registration stops the broker.** When a broker that has
confirmed its identity finds an identity conflict, or a registration it
holds no identity for, it exits with code 1. Its delivery, reflection and
capacity reports stop with it. Kubernetes restarts it, and the restarted
broker finds the conflict at its first pass and stays detached from
central, logging the state once per change and retrying every 30s until
an operator resolves it. A denial (401 or 403) from central is tolerated
for 60s from the first one, as a revocation in progress or a moment of an
apiserver replica lagging. If it lasts longer, the broker turns
Unregistered and reports the error.

**Refused deliveries.** The cell refuses a delivery that changes a bound
copy's allocation fields (its class resources, epoch, Machine, an existing
interface's grant, its binding). The broker backs that copy off, keeps
reflecting its status and deleting it with its original, counts the
refusal in `ectobase_broker_delivery_refused_total`, and reports
`DeliveryHealthy=False/FrozenFieldChange` on the `CellIdentity` and to
central, naming up to 10 copies. A refusal is forgotten once the copy is
delivered, or its original and the copy are both gone. A broker that
starts leading reports `DeliveryHealthy=Unknown/Recomputing` until it has
looked at every copy, since it does not inherit its predecessor's
refusals. **Upgrade central before its cells**: a cell that already
freezes these fields refuses what an older central still changes.

**Observing the certificate.** The broker reports it as the cell's
`CredentialRenewal` condition, whose message says until when the cell can reach central:
`True/Renewing`; `False/RenewalFailing` when the last attempts at a new one failed;
`False/CredentialExpiring` with under a tenth of its life left; `False/CredentialExpired`.
It also exports `ectobase_broker_central_certificate_expiry_timestamp_seconds`
and `ectobase_broker_central_credential_renewal{reason}`. Alert on these.
An expired certificate stops the broker's writes: the heartbeat is no longer
renewed, `Connected` turns False, and after `--cell-grace` the cell is
declared Lost; its Machines wait for the operator ([Execution authority
and a cell's loss](#execution-authority-and-a-cells-loss)). The last `RenewalFailing` or
`CredentialExpiring` stays visible in the meantime. The cell has to join again.

**Central's ectobase API down.** The broker keeps going when central's
ectobase API is down (its `ectobase-apiserver`, behind the APIServices).
The heartbeat Lease is a Lease of central's kube-apiserver, and a broker
whose identity is already confirmed keeps renewing it, also after a
restart, while it runs its host scheduler and hostwatch. It delivers,
reflects and reports once central serves `runtime.ectobase.dev` and
`compute.ectobase.dev` again. A denial (401 or 403) is retried like an
outage for 60s only (above). Its execution authority is not renewed
meanwhile: the cell starts nothing new once it runs out, and regains it
without an operator once the broker has synchronized with central again.

## Execution authority and a cell's loss

A cell starts new execution only while it holds **execution authority**
from central (M2). New execution is a host binding (and the reservation
before it), and the computelet's gated calls ([Activation needs an
allocation](#activation-needs-an-allocation)): `CreateMachine`, `Attach`,
`Stage`, a power-on, `PrepareMigration` and every `Promote`. Running
guests, their observation, adoption after a restart and every cleanup
(stop, `Detach`, `Unstage`, `DeleteMachine`, releases) never need it.

**Delegated Machines are the exception.** Their cell starts and recovers them without
this authority, also once central has declared the cell lost: that is what delegation
is for. What stops them is central's Fence of their range of epochs at the providers
([Turning on delegation](#turning-on-delegation)).

**The authority.** The broker records it on the cell's `CellIdentity`,
`status.authority`: `validUntil`, or `revokedLoss`, and a `message`. Every
write is an update conditional on the identity's resourceVersion. The
broker takes its clock's time `s` just before each heartbeat renewal, and
after a renewal central accepted it sets `validUntil = s + W` (W the
heartbeat Lease's duration, rounded down to the second, never moved back)
when all of these hold:

- the Lease central returned carries no loss marker;
- the broker's central synchronization passed within the last two
  renewal intervals (W/2, at most 20s): its
  registration is confirmed by central's ectobase API, and a list of the
  central instances placed on the cell, read uncached, leaves no cell copy
  whose central original is gone that is not already being deleted (what
  central retired while the cell was away is on its way out first).

| Heartbeat | Central synchronization | Authority |
|---|---|---|
| renewed | recent | renewed |
| failing | any | valid until it runs out |
| renewed | failing (central's ectobase API unreachable, an asymmetric partition) | valid until it runs out |
| loss marker on the Lease | any | revoked at once |

The heartbeat itself keeps renewing in every case. A Lease central
returns with the marker revokes the authority (`revokedLoss` = the loss
ID, no `validUntil`); the revocation stays until a renewal's response
shows that loss readmitted (`compute.ectobase.dev/readmitted` on the
Lease). A renewal central answered before the loss never shows it, so a
late response restores nothing.

**Consumers.** The cell scheduler (before each reservation and each
binding) and the computelet (before each gated call) read the
`CellIdentity` uncached (the cell lets them `get` only `cellidentities/local`)
and go on only while `validUntil` less
`--max-clock-skew` (2s) and a margin of 1s is still ahead of their clock,
and nothing revoked it. The computelet then reads the instance copy
uncached too: a copy deleted before the authority was written is never
activated. A refusal reports `Ready=False/AuthorityUnavailable` on the
copy (`HostScheduled=False/AuthorityUnavailable` from the scheduler); the
broker reflects it onto the central instance. Nothing is rejected or
released, and the call is tried again every 5s. `validUntil` is an
absolute time, so a restarted consumer or broker keeps it.

**Timing.** Central declares a cell lost no earlier than W plus
`--cell-grace` after it saw the last renewal, and it never sees a renewal
before the broker sent it. The controller manager refuses to start unless

    W(1+ρ) + maxClockSkew + 1s < (W + cellGrace)(1−ρ)

with W its `--cell-lease-duration-max` (2m), `--cell-grace` (5m),
`--max-clock-skew` (2s) and ρ = 100 ppm of clock drift. The clock skew
between any two clocks of a cell and central is an **assumption**, not a
measurement: keep the clocks synchronized (NTP), and set the same
`--max-clock-skew` on the controller manager, the cell schedulers and the
computelets. Central counts a Lease longer than `--cell-lease-duration-max`
as only that long, so it publishes that bound on each cell's heartbeat
Lease (`compute.ectobase.dev/lease-duration-max`, seconds), and the broker
grants for no longer than it, whatever its `--heartbeat-duration`, and for
nothing while it is missing. The e2e
environment runs W 30s, cell grace 90s, skew 2s.

**A Lost cell.** The CellReconciler declares a loss by writing a UUID, the
loss ID, and the time on the cell's heartbeat Lease
(`compute.ectobase.dev/lost`, `compute.ectobase.dev/lost-at`), by an
update conditional on the resourceVersion at which it saw the Lease
expired: a renewal that commits first wins. `Lost=True` is the marker's
projection, repaired on every pass, and its message starts `loss <ID>:`.
While a cell is Lost, nothing fences, recovers or migrates away a Machine
placed on it, whatever the Machine's
`compute.ectobase.dev/recover` annotation: its `Recovery` is
`False/AwaitingExclusion`. A Fence created before the loss completes as it
would. Host losses inside a cell that is not Lost recover as before. The
operator's two ComputeCell annotations, which only operators may write
(a cell writes only its ComputeCell's status), go on from
there; see [A Lost cell](operations.md#a-lost-cell-confirming-exclusion-and-readmitting):

- `compute.ectobase.dev/exclusion-confirmed: <loss ID>`: nothing of the
  cell executes any more, for that loss. Recovery then fences
  (`CellLost`, at the hosts' storage addresses) and recovers. An ID of
  another loss confirms nothing.
- `compute.ectobase.dev/readmit: <loss ID>`: the CellReconciler removes
  the marker and records the readmission on the Lease, and clears `Lost`,
  once no Machine whose current epoch is on the cell has a Fence in
  progress. The broker regains the authority at its next renewal after a
  central synchronization.

## The computelet

A Deployment per host of the cell ([A cell](#a-cell)), root, host network,
sharing `/run/ectobase` with the providers' per-host agents. Its
`--host-name` and `--storage-address` come from its `cell.hosts` entry (a
lost host is fenced at its storage addresses), and `--cell-kubeconfig`
names the mounted cell kubeconfig: the computelet reaches only the cell,
never the kube-apiserver of the Kubernetes the cell runs in. A Host
carries no pool or cell label: every Host of the cell is the cell's.
`computelet.priorityClassName` (empty by default) can keep the host's agent
from being evicted before the workloads it runs, e.g.
`system-node-critical`.

The ERI has no watch: the computelet observes each machine every
`--resync-interval` (10s), and a live migration's source every
`--migration-poll-interval` (500ms, at most the resync interval) while its
migration runs. The switch-over, and with it the target's route promotion,
waits for the source to report the migration Succeeded, so this interval,
not the resync, bounds how long a migrated machine's traffic still goes to
its source after the transfer: about half of it on average. Each poll is
one pass of the idempotent create sequence (`Attach`, `Stage`,
`CreateMachine`), only for the machines that migrate.

### A host's plugins

The host's machine runtime has one fixed socket
(`--machine-runtime-endpoint`, a unix socket). While that runtime has
machines, the operation journal keeps its name (what it answers as
`provider`), and no other runtime takes its place: another one does not
know the machines, which does not mean that they ended. If another runtime
serves the socket, the host is not ready and names both; the computelet
calls the runtime for nothing and lets go of nothing. Serve the socket by
the first runtime again, or treat the host as lost
([Confirming that a lost host is off](operations.md#confirming-that-a-lost-host-is-off)).
To change a host's runtime, drain the host first.

Its network and volume plugins put theirs into `--plugin-dir`
(`/run/ectobase/plugins`), which the computelet scans at every
heartbeat: a socket says itself which plugin it is and what it serves,
so a plugin is added or removed without a change to the computelet. The
Host lists them in `status.networkPlugins` and `status.volumePlugins`.
A plugin that fails its check stays listed with `ready: false`; a
socket that never answered is not listed. The Host's conditions
`NetworkPluginsReady` and `VolumePluginsReady` say what is wrong, and
leave the Host's `Ready` alone:

| Reason | Meaning |
|---|---|
| `PluginUnavailable` | a plugin does not answer, or is not ready |
| `DuplicatePlugin` | two sockets report the same plugin name; neither is used |
| `AmbiguousDriver` | two volume plugins list the same driver; no volume of that driver is staged on the host |

### Network plugins and placement

The broker reports the cell's distinct sets of ready network plugins as
`ComputeCell.status.networkProfiles`. Central places an
instance only on a cell with a profile that realizes every interface, and
the host scheduler binds it only to a host whose ready plugins realize
every interface within their capacity (`eri.ectobase.dev/capacity`) and
serve every volume's driver. A plugin
that reports no capacity, or 0, is advertised `unlimited: true`; on the
Host and its allocation record only that marker means unlimited, and a
capacity of 0 is no slots.

Known limitations:

- Plugin capacity can be double-booked for a short time after the host
  scheduler's leader changes, the same as CPU and memory: the new leader
  does not know the bindings the old one assumed but its cache does not
  show yet.
- Central has no per-plugin capacity signal. A cell whose profiles fit can
  still have no host with room for the plugin, and the instance then
  waits there with `HostScheduled=False/NoFit`. A delegated Machine is given back,
  and central tries the next cell.
- Keep plugin attributes shared across a cell's hosts. An attribute that
  is unique per host (a host name, a serial) makes every host a profile of
  its own: the profiles no longer deduplicate and
  `ComputeCell.status.networkProfiles` grows with the cell. The profiles
  and the class capacity are aggregates: they do not prove that one host
  satisfies every requested capability at once (a reservation protocol
  would, later); the cell then reports the instance unplaced.
- An interface added to an instance that is already placed and bound is
  not checked against its host's plugins in the current epoch. Placement
  is sticky and the computelet does not hot-plug NICs, so the machine gets the
  interface at its next epoch, whose placement checks every interface.
  Hot-plug of interfaces, like that of volumes, is a follow-up.

### Host incarnations and retiring a host's credential

A host sees only the instance copies and grant copies bound to its Host's
**current incarnation** (its UID). Deleting a Host retires everything
bound to it: the computelet registers the Host again as a new incarnation,
which sees none of its predecessor's copies, and every open watch of the
host ends at the deletion. That a Host is deleted does not say that its VMs are
off the network: an interface they held is given to nobody else before a Fence
cut it off.

The host's certificate authenticates only its name. Two machines holding
valid certificates for one name are indistinguishable to the cell. To
replace or decommission a host's machine:

1. Issue the new machine's certificate. With cert-manager, first keep the old one:
   `kubectl -n ectobase-system get secret ectobase-hypervisor-<host> -o
   jsonpath='{.data.tls\.crt}' | base64 -d > old-cert.pem`. Then `cmctl renew
   ectobase-hypervisor-<host> -n ectobase-system`, and wait until the `Certificate`
   is Ready. The certificate of the renewal before may be valid too: retire every one
   that the host's `CertificateRequest`s have in `status.certificate`, except the
   newest.
2. Retire the old one: `hack/cell-retire-credential.sh <old-cert.pem>
   "<reason>"`, as a cell admin. It creates the `RevokedHostCredential`
   named after the certificate's fingerprint, then waits until every ready
   cell-apiserver replica answers `/readyz/fence?revision=<its revision>`
   with OK. From then on every replica refuses the old certificate and has
   ended its watches.
3. Only then delete the Host. If the old machine does not come back, go on with
   [After a host is gone for good](cleanup.md#after-a-host-is-gone-for-good): another
   machine gets no VM under the old name while the old Lease is there.

A renewed certificate has another fingerprint and is unaffected. A
`RevokedHostCredential` can be deleted once its certificate has expired
(`spec.notAfter` plus the cell's clock skew bound).

### Activation needs an allocation

Each Host incarnation has a `HostAllocation` record, named after the
host, that the cell scheduler writes: the incarnation's capacity and one
entry per instance copy it bound there. The computelet makes no call that
adds consumption on the host unless the copy's entry is on the record of
its **current** incarnation, with the copy's Machine, epoch and resources
and, for an interface, its plugin. The gated calls are `CreateMachine` of
a machine the host does not have, `Attach` of a new interface, `Stage` of
a new volume, `UpdatePower` from off to on, a migration target's
`PrepareMigration`, and every `Promote`. Releases (stop, `Detach`,
`Unstage`, `DeleteMachine`), adoption of what the host already holds, and
a source's `Migrate` and `CancelMigration` are never gated.

A refused call is reported on the instance as `Ready=False`:

| Reason | Meaning | What to do |
|---|---|---|
| `AllocationMissing` | no record, a record of another incarnation, no entry, or an entry that differs | usually transient: the scheduler reserves before it binds. If it stays, see [Repairing an inconsistent host](operations.md#repairing-an-inconsistent-host) |
| `AllocationQuarantined` | the record has an inventory quarantine, or `restorePending` | wait for the host's inventory to clear it, or resolve what it reports ([Operating a cell](operations.md)) |
| `Overcommitted` | the record is over its capacity; nothing new starts on it | free capacity, or wait for the scheduler to move instances away |
| `AuthorityUnavailable` | the cell holds no valid execution authority: expired, never granted, or revoked by central's loss of the cell | wait for the broker to synchronize with central; after a loss, readmit the cell ([Execution authority and a cell's loss](#execution-authority-and-a-cells-loss)) |
| `WaitingForAuthorization` | the volume provider has not authorized this host for a volume of the copy | usually transient, right after the bind; if it stays, the message says why, as do the Machine's `VolumesAuthorized` and `InstanceReady` ([A volume that is not authorized](operations.md#a-volume-that-is-not-authorized)) |

An `Overcommitted` record, or an allocation quarantine whose entry
matches, still lets a committed live migration complete its promotion on
the target.

**Deleting a Host retires its allocations.** The record, and every entry
on it, belong to the deleted incarnation. The computelet registers the
Host again as a new incarnation, which starts with a new record; nothing
bound to the old incarnation is activated under the new one.

The computelet's operation journal (`--journal-dir`, default
`/var/lib/ectobase/computelet/journal`, persistent across reboots and
initialised once by `ectobase-computelet journal init`) records each such
call before it is made, and the host's runtime inventory on
`Host.status.inventory` reports what the runtime holds. An unresolved
call, or a machine nothing on the record explains, keeps the host
quarantined until an operator resolves it: see
[Uncertain operations and foreign machines](operations.md#uncertain-operations-and-foreign-machines).

### Live migration and paused receive

A host takes part in live migration (`live-migration=true` on its Host)
only when its MachineRuntime advertises all three of
`eri.ectobase.dev/live-migration`, `migration-durable-cancellation` and
`migration-paused-receive`. Without them the host keeps offline
migration. Paused receive means that the target's runtime receives the
guest without running it: the received target reports
`MACHINE_STATE_PAUSED` and stays paused until the computelet's runtime
`Promote`, which it issues only after central committed the migration,
after the network and storage promotions, and after the allocation check
above passed on the target's current incarnation. The computelet never
sends `UpdatePower` to a received target; the runtime refuses it with
`PROMOTION_REQUIRED`. A source can be `MACHINE_STATE_PAUSED` too, after a
migration that failed: see
[A Machine that is Paused](operations.md#a-machine-that-is-paused).

The Cloud Hypervisor provider does not advertise paused receive yet: it
is part of its live-migration qualification, and live migration is off in
its default configuration.

The hosts at both ends check each other's certificate against the CAs of all cells, which
the broker copies into the ConfigMap `ectobase-central-trust`. The machine runtime names
the number of the bundle that it has, and the computelet reports it as
`Host.status.trustNumber`. The cell counts on a bundle (`CellIdentity`
`status.trustConfirmed`) once every host has it that can migrate live, or ten minutes
after it came. A host with an older one is `Ready=False`, reason `TrustBehind`, and has no
`live-migration` label: nothing new starts there and nothing leaves it live, while its VMs
run on. See
[A host without the newest CAs](operations.md#a-host-without-the-newest-cas). A host whose
runtime cannot migrate live needs none of this.

A target reports `MigrationTargetReady` on its instance: `True` once it is
prepared for its attempt, with the reason `GuestReceived` once it has the whole guest, `False` when its host turned ineligible before
it was prepared, or when its runtime lost the received guest (its VMM
ended). Before central commits, `False` rolls the attempt back on the
source's answer; a source that already reported success rolls it forward.
After the commit, a target whose received guest is lost is never
promoted: it asks central for recovery (`RecoveryRequested=True`, reason
`Terminated`, message `ExecutionStateLost`), and central recovers the
Machine once the host let go of its epoch. Live migration
keeps a guest's memory only through a successful transfer; a target
whose VMM dies afterwards restarts cold.

### Live migration capabilities

Live migration is allowed only where every provider involved really
supports it. Operator policy can take it away but never add it:

```
live migration allowed =
  the MachineClass allows Live
  AND the source host's MachineRuntime supports the protocol, with the newest CAs of its cell
  AND a destination host's MachineRuntime supports it, in the source's migration group
  AND every volume's storage provider supports writer handoff
  AND every network provider supports the transfer
  AND the destination satisfies placement
```

Each term has its key and the place that checks it:

| Term | Provider key (Identity capability) | Checked by |
|---|---|---|
| class | none: `MachineClass.spec.migration.modes` | central |
| source and destination runtime | `eri.ectobase.dev/live-migration`, `eri.ectobase.dev/migration-durable-cancellation`, `eri.ectobase.dev/migration-paused-receive`, all `"true"` | the computelet labels its Host `runtime.ectobase.dev/live-migration=true` only with all three; central reads the source's label, the cell scheduler places a live target only on a labelled host of the source's migration group (`eri.ectobase.dev/migration-group`), and the computelet itself refuses `PrepareMigration` and `Migrate` while its runtime lacks one |
| storage | `eri.ectobase.dev/volume-writer-handoff: "true"` on the VolumeRuntime | the volume provider publishes `writer-handoff` in `VolumePool.status.capabilities`, and sets each grant's `status.liveMigration` to the VolumeClass's `liveMigration` AND that capability, with `status.liveMigrationRefusal` (`ClassDisallows`, `ProviderLacksWriterHandoff` or `PoolUnknown`) |
| network | the network provider's `Constrain` answer | the grant's `status.liveMigration`, AND the NetworkAttachmentClass's `liveMigration` |

Policy can only disable: a MachineClass without `Live`, a VolumeClass or
NetworkAttachmentClass with `liveMigration: false`, a drain, or a
migration-group choice each removes live migration. A
`runtime.ectobase.dev/live-migration=true` label set on a Host by hand is
removed by the host's computelet at its next heartbeat when its runtime
lacks the protocol.

One more thing only delays a live move, and refuses none: the source's cell has to be
`Connected` and `Trusted` in central, so that the hosts of every cell know the CA of its
hosts. Until then the Machine waits with `Migration=False`, reason `Queued`. A move to
another cell needs it once more before the guest is sent.

When a term fails:

- an explicit `Live` request is `Blocked` with `Live was asked for, but`
  and every failing term, each naming the missing capability; nothing
  starts (no attempt, no Fence, no burned epoch). For storage it reads
  `volume attachment <name>: the storage provider of volume pool <pool>
  does not support writer handoff (eri.ectobase.dev/volume-writer-handoff);
  request Offline`;
- `Auto` moves the Machine Offline when its class allows Offline, with
  `offlineReason: live refused: <reasons>`, and is `Blocked` otherwise;
- a live target that no host can receive reports
  `HostScheduled=False`, naming each host and what it lacks. The Machine's
  `Migration` condition repeats it while the attempt prepares, and the
  attempt rolls back with that message; an explicit `Live` never turns
  into `Offline`.

**No provider combination is qualified for live migration yet.** The Ceph
volume provider does not advertise the writer handoff (its mechanism is
being qualified), and the Cloud Hypervisor provider does not advertise
paused receive, and keeps live migration disabled by default. With them,
every live migration is refused and offline migration is the only move:
an explicit `Live` is `Blocked`, and `Auto` goes Offline.

## Provider identities

Central admits a provider's facts only from the identity an operator
registered for it: a ServiceAccount of the namespace `ectobase-providers`,
by name and UID. Register a volume provider on its VolumePool and a
network provider on a NetworkPlugin named after its plugin:

```yaml
apiVersion: storage.ectobase.dev/v1alpha1
kind: VolumePool
metadata: {name: ceph-a}
spec:
  identityRef: {name: ceph-a, uid: <ServiceAccount UID>}
---
apiVersion: networking.ectobase.dev/v1alpha1
kind: NetworkPlugin
metadata: {name: evpn}
spec:
  identityRef: {name: evpn, uid: <ServiceAccount UID>}
```

Every replica of a provider runs as that one ServiceAccount. Its facts
are the pool's status, a plugin's status, its own entry of each Fence, its
HostProviderStatus reports (whose `providerRef.uid` is the pool's or the
plugin's UID), the status of its grants and, for a volume provider, that of
its Volumes. A provider identity writes no spec and creates or deletes none
of these objects; of a grant or a Volume it may change its own finalizer
beside the status, of its VolumePool the labels. A Volume and its grants
are those of the pool of that name, a network grant is that of the plugin
its `spec.pluginRef` names by name and UID.
Recreating the ServiceAccount, or changing `identityRef`,
replaces the identity, and central refuses the old one at once. A report's
`status.exclusionGuarantee` (`Provided` or `NotProvided`) is the
provider's declaration; `Provided` cannot be withdrawn while a Fence names
the provider or a grant depends on it.

Central's chart creates the namespace and the ClusterRoles
`ectobase-volume-provider` and `ectobase-network-provider`. A provider's
own chart brings the rest: its ServiceAccount and the binding to its
ClusterRole, its registration, a Role on its provider Lease (below), its
leader election and, for a volume provider, the pull Secrets it reads (a
Volume whose pull Secret it may not read waits with
`Ready=False/SourcePullFailed`).
Whatever registers a provider, a chart's hook for example, runs in another
namespace than `ectobase-providers`, where every ServiceAccount counts as a
provider. It must be allowed to update the VolumePool or NetworkPlugin of
that name: central admits no other creation of one.

**Keep a registration across upgrades.** A VolumePool or NetworkPlugin
that is deleted and created again under its name is another provider. The
new network provider gets no call for its predecessor's grants: they show
`Ready=False/NoProvider` and wait for an operator ([A network provider that
was registered again](operations.md#a-network-provider-that-was-registered-again)).
Volume grants are not checked that way yet, so do not delete a VolumePool
that has volumes. Without its registration a provider writes nothing at
all: delete it last, and if it is gone too early, see
[Removing a provider](operations.md#removing-a-provider).

**Provider Lease.** The leading replica of a provider renews
`network-plugin.<plugin>` or `volume-pool.<pool>` every 10s, for 40s, in
its `--provider-lease-namespace` (default `ectobase-system`), which must
equal the controller manager's flag of that name. The provider needs `get`,
`create`, `update` and `patch` on that one Lease by name; the chart's
admission policy `ectobase-provider-leases` lets nobody else create it. A
Pending grant whose provider has no live Lease shows
`ProviderAvailable=False/NoProvider`, and its Machine
`VolumesReady=False/NoProvider` or `NetworkReady=False/NoProvider`. The same
holds in a cell for the grants of its delegated Machines, by the Lease that the
provider renews there ([A provider that serves cells directly](#a-provider-that-serves-cells-directly)):
the Machine shows `HostScheduled=False/NoProvider`.

### Provider readiness and placement

A placement needs every provider it uses to be ready for the host: the
host's machine runtime, the storage provider of each volume and the
network provider of each interface. There is no opt-out, so every provider
must implement `AssessHosts`. A provider it does not use takes no part: a
Machine without volumes is placed while the storage is out.

Ready means a report (`HostProviderStatus`) of the host's present
incarnation that is current, has `Ready=True` and declares whether the
provider gives an exclusion guarantee, with `FenceIntegrityHealthy=True`
if it does. A storage or network provider's reports stay current only while
its Lease is renewed (a process runs) and the assessment sequence on it
advances at least every 90s (the assessments make progress). When either
stops, central makes all of the provider's reports stale until it has
assessed the hosts again.

The provider assesses every host at least every 10 s, but writes a report only
when it says something else than before, or when central made it stale. So the
age of a report means nothing: one written days ago is current as long as the
Lease is renewed and its sequence advances. To see whether a provider is alive,
look at its Lease. The same holds in a cell that a provider serves directly.

A Machine that waits says why in its conditions. The first three rows show
before central has placed it in a cell. A provider that is out as a whole
serves no new grant.

| Condition of the Machine | Meaning |
|---|---|
| `VolumesReady=False` or `NetworkReady=False`, `NoProvider` | no provider process serves the pool or the plugin; the message names it and the volume or interface |
| the same, `ProviderUnavailable` | the provider runs, but its backend is not ready (Ceph is out, for example); the message names the VolumePool or NetworkPlugin and the volume or interface |
| `HostScheduled=False`, `Unschedulable` | no cell takes the Machine; the message says how many cells central looked at, what ruled them out, and of those without room, how many hosts are schedulable, in quarantine or draining. For a delegated Machine it names a provider that does not serve the cell |
| `HostScheduled=False`, `NoProvider` | the Machine is delegated, and a provider does not serve its cell any more; the message names the cell, the volume or interface and the pool or plugin. Start the provider, or see in its log why it does not reach the cell |
| `HostScheduled=False`, `IntegrityIncident` | the storage provider refuses a volume under an integrity incident, before the Machine has a host; the message names the volume and gives the provider's answer. The Machine stays in its cell, as another one has the same storage, and starts by itself once the incident is resolved |
| `HostScheduled=False`, `ProviderIneligible` | a host of the cell has room, but a provider is not ready for it; the message names the provider and why. A delegated Machine is then given back to central |
| `HostScheduled=False`, `NoFit` | no host of the cell has the capacity, the plugins or the volume drivers. A delegated Machine is then given back to central |
| `InstanceReady=False` | the machine is placed and has not reached what it should do; the reason is the instance's (`WaitingForGrants`, or one of a refused call, below), and the message begins with the epoch it is of |

`ProviderUnavailable` shows only on a grant that is not Ready yet. The grants
of a running or placed Machine are not touched by an outage.

The reasons a message gives for a provider are `ProviderNotRegistered`,
`NoProviderReport`, `StaleProviderReport`, `ProviderNotReady`,
`ExclusionUndeclared` and `FenceIntegrityUnhealthy`.
A volume grant whose VolumePool is not registered fits no host either:
`ProviderIneligible` with `ProviderNotRegistered`, naming the pool.
The instance is placed on its own once a report changes for the better, or
once the pool is registered and its provider has assessed the hosts. Running
instances are never disturbed. When a provider is out on every host of a
cell, central can refuse the cell without naming that provider; the
reports show it (`kubectl get hostproviderstatuses`).

Central projects, on each ComputeCell's `status.providers`, the providers
that apply to the cell (reachable VolumePools, the network plugins of its profiles, the providers of its grants and of the Fences of its instances);
a cell's broker reads them there and reads no provider object.

### Host authorization

A Ready volume grant carries no credential. Once the
cell bound the instance to a host, its broker records that host on the
central grant (`status.hostBinding`), and the volume provider authorizes
exactly that host (`AuthorizeHost`) and writes the credential to
`status.authorization`. The computelet stages the volume only with an
authorization for its own Host incarnation. Core refuses a provider that
returns a credential from `Publish`, so upgrade core and the volume
provider together.

### Host fencing at the network

When a host is lost, its Machines run elsewhere only after it is cut off.
At the storage that always holds. At the network it depends on the
provider, and `NetworkAttachmentClass.spec.hostFencing` says whether the
class needs it:

| `hostFencing` | The provider declares `eri.ectobase.dev/subject-fencing` | It does not declare it |
|---|---|---|
| `Required` (also when empty) | the Machine's interfaces are cut off on the lost host, then it recovers | the Machine waits for its host: `Recovery=False/HostFencingUnavailable` |
| `NotRequired` | the same | the Machine recovers without: the Fence says that its interfaces were not cut off there |

What a provider declares is on its NetworkPlugin (`status.capabilities`). evpn
declares it. A simple network without a controller that could cut a host off
cannot, so its Machines are less resilient to a lost host. You have the choice:

- With `Required` nothing is ever started twice. The Machine waits for its host
  and starts again by itself when the host is back, or simply runs on if the
  host was only away. If the host is gone for good, you [order the recovery and
  confirm that the host is
  off](operations.md#a-network-that-cannot-cut-off-a-lost-host).
- With `NotRequired` the Machine recovers at once, and you accept the risk: a
  lost host that still runs may use the same MAC and IP address as the recovered
  Machine.

A change of the class affects new grants only: an interface keeps the
policy it was created with, also across a recovery. The last word of the
provider counts, also while it does not run.

The cut is about the one interface: it loses its way into the network on every
host that had it. The provider needs to know nothing of the lost host. The
guest may still reach others on its own host. The lost host's other Machines
keep their network until they recover too.

evpn withdraws the routes, but does not stop a host from sending ([The cell
PoC](poc.md#known-limitations)).

The loss of a whole cell (`CellLost`) waits for no cut: the operator's
[confirmation of its exclusion](#execution-authority-and-a-cells-loss)
stands for it, and the Fence says so. The `Manual` Fence of
`compute.ectobase.dev/recover` waits like any other for a lost host. If central
knows of no loss, it still waits on a network without `subject-fencing`, with
`Required`: the order says nothing of the host, where the VM may still run.
It takes the operator's
[confirmation](operations.md#confirming-that-a-lost-host-is-off).

A provider may refuse a host that it cut off as a whole: such a host is not Ready
for that provider and takes no new Machine that needs it. When that ends is the
provider's to say.

### A provider that serves cells directly

By default a provider talks to central only, and a cell gets its volumes and
interfaces through central's grants. A provider can also serve the cells directly:
with `--cell-certificate-dir`, its client certificate for them. It then serves the
grants and Fences of the Machines that central delegated to a cell, over the cell's
own API, also while central is away. Its backend has to advertise delegation for that,
which the charts switch on with `enableDelegation` (false by default).
[Turning on delegation](#turning-on-delegation) has every step, in order.

**Which cells there are** the provider reads in central, from the ComputeCells. It
needs no list and no restart. It serves each cell that publishes where its API is
(`status.endpoint`, which the cell's broker writes) and has `hostRanges`:

| The ComputeCell | The provider |
|---|---|
| is new | connects |
| has another address or CA | connects anew |
| publishes a CA that another cell has already, or a host range of it | does not serve it, and goes on with the other one. It logs which cell that is and sets `ectobase_provider_cell_refused{cell}` to 1 |
| is `Retired` and empty (`Retired=True`), or gone | ends the connection. While something still names the cell the provider stays, because the grants end only with its answers |
| is `revoked` | ends the connection, until it is not revoked any more |

While central does not answer, nothing changes: the provider goes on with the cells it
knows.

**It keeps what it knows** in a ConfigMap in central's Kubernetes
(`--known-cells-configmap`): the name, UID, address, CA and ranges of each cell, 2 to
4 KiB, so about 250 cells fit. The ConfigMap is also mounted into the provider
(`--known-cells`), which reads it when it starts. So a container that restarts while
central is away serves its cells again. A new pod does too, as long as Kubernetes can
start it. The provider's chart makes the ConfigMap empty and lets the provider `get`
and `update` it, by its name. A cell that was revoked while the provider did not run is
served until central answers.

**Which cell a call is for** is decided by the ComputeCell, never by what the cell
says: its UID goes into every call the provider makes for the cell.

**The certificate.** In each cell the provider is `system:provider:<enforcer>`
in the group `ectobase:cell-providers`, by a client certificate of the
[providers' CA](#the-providers-ca). The enforcer is `volumepool/<pool>` or the
network plugin's name, so every pool and every plugin has one certificate, for all
cells. The directory holds `tls.crt` and `tls.key`. They are mounted, so replace the
Secret to renew the certificate: the provider takes it up within a few minutes (the
kubelet updates the mounted files, and an open connection reads them again every five
minutes), without a restart. Keep the old certificate valid for that long. A stolen
one is [taken back](#taking-back-a-providers-certificate) in each cell.

**The ranges** are `ComputeCell.spec.hostRanges`. An address outside them is never
used for the cell: the host is not Ready for the provider there, volumes are not
authorized, and a Fence that names it is `Failed`. Each message names the address. A
range shows that an address is in the cell's administrative domain. It does not show
that the cell named every address through which an old writer reaches the storage.

`hostRanges` are set when the ComputeCell is created and never change, and
no two cells' overlap. Choose them so that the cell can grow. A ComputeCell
without any is allowed, but no provider serves it directly, and no address of its hosts
is ever used, so a lost host of it is not cut off by address.

**The rate.** `--cell-api-qps` and `--cell-api-burst` (`50` and `100`) limit the
provider's requests to a cell's API. Each cell has a budget of its own, so a slow
cell takes nothing of another's. As in the other processes the limit counts for each
kind of object, not for the process as a whole.

**The network.** The provider connects to each cell's API, and nothing of the
cell connects to the provider. On the cell's side `cell.networkPolicy` limits
who reaches the cell-apiserver: `providers` and `nodes` are lists of CIDRs, and
each opens the cell-apiserver's port and nothing else of the cell. A NodePort
with `externalTrafficPolicy: Cluster` shows every client with a node's address;
set `cell.service.externalTrafficPolicy: Local` if the policy is to tell them
apart, with a `cell.server` that names the node of the cell-apiserver. On the
provider's side `egressPolicy` limits the provider to the networks you list, and the
cells' APIs have to be in one of them. It is off by default, since a policy
without Ceph or central in it cuts the provider off, and it does not apply to
the evpn controller while that runs in its node's network
(`controller.hostNetwork`, the default). Both need a network plugin that
enforces NetworkPolicies.

**One process for all cells.** One process serves all cells of a pool or plugin. What
that has to guarantee, each on its own:

| Guarantee | Today |
|---|---|
| a cell acts only on what central delegated to it | required |
| one writer per volume | required |
| a cell fences only addresses in its own ranges | required |
| the content of a request is bounded, and a malformed one stops only itself | required |
| a cell that sends many requests for long does not slow down the others | not yet |
| the others stay available when the shared provider, backend or network fails | no |

Everything of the **evpn** controller runs inside one election, and
`controller.replicas` adds standbys. The controller's own state (FabricSubjects, the
FabricEpoch, its election Lease) is in central's kube-apiserver by default, so
a cell recovers a Machine without central's ectobase API, but not without that
kube-apiserver. `controller.state.kubeconfigSecret` names another API server
for it. The chart then puts what that one needs into the ConfigMap
`<release>-controller-state`, for you to apply there. Decide it at the first
install: moving the state is not supported, and the controller refuses to
start on an empty state while central still has one.

### Adding a cell that providers serve directly

1. **Choose the ranges** of the storage addresses that the cell's hosts have
   and will have. They must not overlap another cell's.

2. **Create the ComputeCell** in central, with the ranges; they cannot be
   added later.

   ```yaml
   apiVersion: compute.ectobase.dev/v1alpha1
   kind: ComputeCell
   metadata: {name: cell-a}
   spec:
     lifecycle: Cordoned          # Active once the last step is done
     hostRanges: [10.1.0.0/24]
   ```

3. **Install the cell**: its certificates and its [chart](#a-cell), and
   [let it join central](#the-broker-and-its-credentials).
   `cell.hosts[].storageAddresses` must be in the ranges. With
   `cell.networkPolicy`, list where the providers connect from.

4. **Wait for the providers.** The cell's broker publishes the address and the CA, and
   each provider then connects by itself and renews its Lease in the cell. The
   broker lists those that do on the ComputeCell:

   ```
   kubectl get computecell cell-a -o jsonpath='{.status.servingProviders}'
   ```

   If one is missing, look at the provider's log: it names the cell and what
   is wrong. Or it is well on none of the cell's hosts, which its
   `HostProviderStatus` objects in the cell say. Central places a delegated Machine only in a cell that lists every
   provider of its volumes and interfaces. Then set the ComputeCell's `lifecycle`
   to `Active`.

To remove a cell, retire and delete its ComputeCell ([Cells](#cells)). The providers
need no change.

### Turning on delegation

**Delegation is off by default.** The security review that was to come before it is
turned on was done on 2026-12-25, and its findings are fixed. This section lists all it
takes; the details are behind the links.

With delegation a cell recovers and drains its Machines by itself, also while
central is away. Central gives the cell a range of epochs for each such Machine
([what the cell does with it](#the-cells-processes)). There is no switch in central
and none in the cell:

- **The provider offers it**, with `--enable-delegation`. That counts for its whole
  pool or plugin and says nothing about cells.
- **The MachineClass asks for it**, with `spec.recovery.delegated`.
- **The provider's certificate** for the cells lets it connect to them. Each cell reports
  which providers serve it (`status.servingProviders`), and central places a delegated
  Machine only where all of its own do.

**What does not stop a cell any more.** For its delegated Machines a cell needs no
[execution authority](#execution-authority-and-a-cells-loss). The loss of the
cell does not stop it from starting and recovering them. `spec.revoked` on its
ComputeCell does: it closes central's API to the cell and ends the providers'
connections to it. The cell gets no volume and no interface any more, so it starts
nothing new that needs one. What runs there ends when central has fenced its epochs at
the providers, or when it is deleted.

**In this order:**

1. **Check the providers.** Every interface and every persistent volume of the
   Machine needs a provider that supports delegation. Ceph and evpn do. With
   evpn, decide first where the controller keeps its state: by default a cell
   recovers nothing while central's kube-apiserver is away, and the state
   cannot be moved later
   ([One process for all cells](#a-provider-that-serves-cells-directly)).

2. **Check the cell.** Its ComputeCell needs `hostRanges`, which cannot be added
   later. Its cell controller manager has to run, as it does the recovery:
   `RecoveryControllerReady=True` on the ComputeCell. For Ceph, the hosts' volume
   plugins need their certificates, or a drained host never gets rid of a volume
   ([Release statements](#release-statements)).

3. **Issue a client certificate for each provider**, one for all cells, of the
   [providers' CA](#the-providers-ca): `system:provider:volumepool/<pool>` for each
   pool and `system:provider:evpn.ectobase.dev` for evpn. With cert-manager its Secret
   is in central already.

   Let only operators read the Secrets of the providers' namespace: whoever reads
   one has the provider's identity in every cell, and it cannot be retired before it
   expires.

4. **Let the provider reach the cell's API**, if `cell.networkPolicy` or the
   provider's `egressPolicy` is set
   ([The network](#a-provider-that-serves-cells-directly)).

5. **Set the providers' values** and upgrade their releases:

   ```yaml
   # the Ceph chart
   volumeprovider:
     enableDelegation: true      # for all pools of the release
   volumePools:
     - name: ceph-a
       # ... as before
   ---
   # the evpn chart
   controller:
     enableDelegation: true
   ```

6. **Check both sides before you go on.** In central, each provider says what it
   supports. The list has to contain `delegation`:

   ```sh
   kubectl get volumepool ceph-a -o jsonpath='{.status.capabilities}'
   kubectl get networkplugin evpn.ectobase.dev -o jsonpath='{.status.capabilities}'
   ```

   In each cell, every provider renews a Lease:

   ```sh
   kubectl --kubeconfig <cell admin> -n ectobase-election get lease \
     volume-pool.ceph-a network-plugin.evpn.ectobase.dev
   ```

7. **Make a MachineClass that asks for it.** `spec.migration` can stay unset: that
   allows `Live` and `Offline`. When a host is drained, its Machine then moves live
   if the volumes, the networks and both hosts allow that, and offline otherwise.
   With `Live` alone it never moves offline. That holds inside the cell and, if the
   cell has no other place for it, for a move to another cell, which needs central
   to start.

   ```yaml
   apiVersion: compute.ectobase.dev/v1alpha1
   kind: MachineClass
   metadata: {name: small-delegated}
   spec:
     resources: {cpu: "1", memory: 1Gi}
     recovery: {delegated: true}
   ```

8. **Create a Machine of this class** with at least one persistent volume
   (`volumeRef`). Without one, nothing would keep two runs of it apart.

**Machines that exist already stay as they are.** The class is asked once, when a
Machine gets its first epoch. After that neither a change of the class nor a
recovery changes who recovers the Machine. To change it, delete the Machine and
create it again with the same Volume, which outlives it. It is a new Machine then
and may get another MAC and IP address.

**How you see that it works.** A healthy delegated Machine shows:

| Where | What |
|---|---|
| Machine | `DelegationReady=True/Delegated`; the message has the range of epochs |
| Machine | `LocalEpochsAvailable=True` |
| Machine | `status.executionEpoch`, the epoch that its cell runs, is above `status.epoch` |
| its MachineInstance in central, `<machine>.e<epoch>` | the role `Assignment`, `status.delegation.phase: Active`, and no `LocalRecovery` |

To see it at work, drain the Machine's host
(`spec.drain` of the Host, in [the cell](#the-cells-processes)). `status.executionEpoch`
goes up and `status.epoch` stays.

**What a forgotten step looks like:**

| Forgotten | What you see |
|---|---|
| `recovery.delegated` in the class | no `DelegationReady` on the Machine. It runs, and central recovers it |
| `enableDelegation` of a provider, or a provider that cannot do it | `DelegationReady=False/ProviderDoesNotSupportDelegation`; the message names the pool or plugin. The Machine does not start, and central does not take it over. For a volume or interface that is added later, `VolumesReady` or `NetworkReady` has this reason |
| a persistent volume | `DelegationReady=False/NoPersistentVolume` |
| the provider's certificate for the cells, a valid one, or the way to the cell's API | `DelegationReady=True`, but the Machine does not start: `HostScheduled=False/Unschedulable`, and the message names the provider that does not serve the cell ([Provider readiness and placement](#provider-readiness-and-placement)). It is missing in the ComputeCell's `status.servingProviders`, and the provider's log names the cell and the cause |
| a host's address in the provider's `hostRanges` | the provider refuses the host: `HostScheduled=False/ProviderIneligible` if no other host takes the Machine; the message names the provider and why |
| the volume plugin's certificate or the cell's CA at the Ceph provider | the Machine runs. A drain gets stuck: `LocalRecovery=False/Releasing` on the MachineInstance |
| the cell controller manager | `RecoveryControllerReady=False` on the ComputeCell. New delegated Machines do not start there, and none is recovered |

`DelegationReady=False/DelegationPreparing` is normal for a moment. If it stays, the
message names the grant that its provider has not accepted, and why.

**Restoring a backup.** While Machines are delegated, never bring back an old copy of
evpn's own state: it is what keeps a fenced epoch out. After every restore of a cell's
etcd, [the procedure for it](operations.md#restoring-a-cells-etcd) comes before anything
else of that cell runs.

**Turning it off again.** The order matters. A provider whose switch is off refuses
every call of a cell, and also the end of a delegation. Delegated Machines then run
on, but nobody recovers them and none can be deleted. They still show
`DelegationReady=True`. If that has happened, turn the switch on again.

1. Take `recovery.delegated` out of the classes. New Machines are then central's.
2. Delete the delegated Machines, and create them again if you still need them. There
   is no other way back: every further epoch of a delegated Machine is delegated too.
3. Wait until this lists nothing:

   ```sh
   kubectl get machineinstances -A -o json |
     jq -r '.items[] | select(.spec.role == "Assignment") | "\(.metadata.namespace)/\(.metadata.name)"'
   ```

4. Set `enableDelegation: false`.

Do not go back to a provider release that does not know delegation. The Ceph
provider's guide says what happens to volumes that were ever delegated (*Cells and
delegation* in its `docs/operations.md`).

## RBAC

In central, the controller manager gets the four ectobase API groups (all
verbs but an operator's `confirm-exclusion` on Fences, [Cells](#cells), and
`recover` on Machines), Leases, events (create, patch) and namespaces (get, list, watch);
it creates no namespaces. In `ectobase-cells`
it gets the rights to make each cell's objects ([Cells](#cells)). It approves
requests for certificates of `kubernetes.io/kube-apiserver-client`, for the cells only.
The cells share the ClusterRole `<release>-cell`, bound once to
the group `ectobase:cells`
([Central requirements](#central-requirements)): it holds the coarse
rights kube-apiserver checks before it proxies a request to the ectobase
apiserver, which then decides each request by cell and object. Its
rules equal `centralcell.ClusterRoleRules()`. `<release>-cell-certificates` lets
the cells and the bootstrap tokens of `cell-join.sh` make and read requests for
certificates.

Three annotations are an operator's word and take a verb of their own, beside the
right to edit the object. The chart gives the verbs to nobody; a cluster admin has
both:

| Verb | On | For |
|---|---|---|
| `confirm-exclusion` | `fences` in `runtime.ectobase.dev` | `runtime.ectobase.dev/host-exclusion-confirmed` ([Cells](#cells)) |
| `recover` | `machines` in `compute.ectobase.dev` | `compute.ectobase.dev/recover`, set or changed: it cuts a Machine's epoch off and starts the next one, whatever holds the recovery back |
| `recover` | `machines` in `compute.ectobase.dev` | `compute.ectobase.dev/reschedule`, set or changed: it gives a Machine [a new place](operations.md#a-new-place-for-machines), and cuts its host off if [too many hosts are lost](operations.md#many-hosts-lost-at-once) |

The same word for a whole cell, `compute.ectobase.dev/exclusion-confirmed` on its
ComputeCell, has no verb of its own: whoever may edit ComputeCells may give it, and
`readmit` as well. Give that right to operators only.

A tenant's role must list its verbs: `verbs: ["*"]` contains `recover` too. A
tenant may leave the annotations as they are, or remove them. Give a tenant nothing in
`runtime.ectobase.dev`: a VolumeAttachment shows the credential of its volume.

In a cell the chart grants two things, both to the broker: it reads and updates the
Secret `ectobase-cell-central` and the ConfigMap `ectobase-central-trust`. The
cell-apiserver authorizes its clients by their certificates (the broker as a cell controller, each
computelet as its host, restricted to what its bindings give it), and the
other components' ServiceAccounts mount no token. No component reads
any other Secret, but central's controller manager the certificate of the [providers'
CA](#the-providers-ca): the kubeconfigs and certificates are mounted, not read
through the API. Narrower rules for the controller manager on the ectobase
groups are a follow-up.

## Tests

- `make test-chart`: `helm lint`, renders of the defaults and each
  `ci/*-values.yaml` (central, cert-manager, a cell) validated by
  kubeconform, and the golden files of the central and cell profiles
  (`make chart-golden` rewrites them); also the offline flake check
  `checks.chart`.
- `make test` includes the chart's Go tests (`internal/charttest`,
  `cmd/*/chart_test.go`): they render the chart with `helm template`.
- `make kind-smoke`: central (with the UID header, `hack/kind-central.yaml`)
  and a cell in kind. It checks etcd's TLS and NetworkPolicy; cell-a's
  objects bound to its UID; the cell's certificates from `hack/cellpki`
  and its anonymous health paths; the cell joined with `hack/cell-join.sh`, registered with its `CellIdentity`, renewing the heartbeat as it,
  `Connected` and `HealthReported`, and electing in the cell; the cell's
  certificate answered NotFound for another cell's grant and for an earlier cell-a's
  (another UID), and Forbidden for an unselected list; the computelet scheduled; certificates kept by `helm
  upgrade`; and the garbage collector deleting the cell's objects once
  its `ComputeCell` is gone.
- `make cert-manager-smoke`: a cell in kind with a real cert-manager. It
  issues the cell's certificates, renews all of them while nothing restarts,
  and gives the cell's CA a new key, upgrade by upgrade.
- `make test-nix-eri`: the Nix build compiles the working tree's `eri/`
  (the vendor directory holds no copy of it, so editing `eri/` does not
  change `nix/vendor-hash`; after core starts or stops importing an `eri`
  package, run `make vendor-hash`).
- `make check-eri-version`: `go.mod` requires the `eri` of this commit. CI
  runs it on every push to `main`.

## Working across the repositories

The providers require core and its `eri` module from the Go module proxy,
at the commit their `go.mod` pins. `make dev-workspace` (here or in any
provider) writes `../go.work`, which uses the sibling checkouts that exist
(core, `eri`, the three providers; add `apiserver-kit` through
`WORKSPACE_MODULES`), so `go build` and `go test` there use the local core.
No repository tracks it, `GOWORK=off` builds without it, and the Nix builds
(images, `checks.chart`) never see it. Delete `../go.work` to go back.

Core uses its own `eri/` through a `replace`, which other modules do not see:
they get the version that core's `go.mod` requires. After committing a change
of `eri/`, run `make eri-version` and commit the result, so that a module that
depends on core gets the matching `eri` without naming it.

After core's commit is pushed, `make bump-core REV=<core commit>` in each
provider moves its pin: `go.mod`, `go.sum` (tidied with `GOWORK=off`) and
`nix/vendor-hash`.
