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
the namespace of the hosts' and pools' Leases.

- **Central** (the defaults): etcd, the aggregated apiserver serving
  `compute`, `storage`, `networking` and `runtime` (`apiserver.mode:
  central`), the controller manager.
- **A cell** (`ci/pool-values.yaml`, which also supplies etcd's certificate
  Secrets for the golden file: leave those out to have them generated): a
  pool's execution API, `apiserver.mode: cell`, `controllerManager.enabled:
  false`, `computelet.enabled: true` with `--cpu`, `--memory` and the
  providers' endpoints, the hosts in `cell.hosts`, and the pool's broker.
  See [A cell](#a-cell).

`apiserver.mode: pool` (an aggregated pool cluster) is gone and fails the
render: a pool cluster runs a cell. Recreate labs that ran it; nothing
migrates.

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
cell's is installer-issued, see [A cell](#a-cell)). One of:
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

A cell is a pool's execution API: the cell-apiserver (`apiserver.mode:
cell`) serves the runtime group (without central's Fences) and Leases,
standalone on its own TLS endpoint, on its own etcd. Nothing of it is
aggregated into the pool cluster's kube-apiserver, which only runs the
pods: no cell component reads or writes it, and the chart grants the
cell's ServiceAccounts nothing there (their tokens are not mounted).

```yaml
apiserver:
  mode: cell
controllerManager:
  enabled: false
cell:
  server: https://<node IP>:30443   # what every cell client dials
  pool: pool-a                      # --pool: a Host's pool label must name it
  hostLabelKeys: [zone]             # labels a host may set besides pool and migration labels
  hostLeaseDuration: {min: 20s, max: 60s}   # must contain computelet.flags.lease-duration
  service: {type: NodePort, nodePort: 30443}
  tlsSecret: ectobase-cell-tls      # tls.crt, tls.key: serving; ca.crt: the cell CA
  brokerSecret: ectobase-cell-broker
  hosts:
    - name: host-1                  # the Host's name: a DNS-1123 label
      node: worker-1                # the node its computelet runs on
      storageAddresses: [10.0.0.11] # the host's storage-network addresses
computelet:
  enabled: true
  flags: {cpu: "32", memory: 128Gi, ...}
brokers:
  - name: pool-a
    pools: [pool-a]
    centralKubeconfigSecret: central-kubeconfig
```

The cell-apiserver is reached through its Service, a NodePort (30443 by
default) so that clients outside the pod network (the computelets run on
the host network) reach it at `cell.server`. Its readiness (`/readyz`) and
liveness (`/livez`) probes are anonymous; every other request needs a
client certificate of the cell's CA.

**Certificates are installer-issued** (cell-apiserver spec §5): the chart
issues none, and `certManager.enabled` and `apiserver.tls.existingSecret`
fail the render in a cell. One CA per cell; a certificate of another cell's
CA never authenticates, even for a host of the same name. Each Secret holds
`tls.crt`, `tls.key` and the cell CA as `ca.crt`:

| Secret | Certificate | CN | O |
|---|---|---|---|
| `cell.tlsSecret` (`ectobase-cell-tls`) | serving: a SAN for `cell.server`'s host | any | — |
| `cell.brokerSecret` (`ectobase-cell-broker`) | the broker | `ectobase:broker` | `ectobase:cell-controllers` |
| `ectobase-hypervisor-<host>`, per `cell.hosts` entry | the host's computelet; one IP SAN per storage address | `system:hypervisor:<host>` | exactly `ectobase:hypervisors` |
| (kept by the operator) | a cell admin | any | `ectobase:cell-admins` |

A host's certificate names its storage addresses as IP SANs, and the cell
admits on its Host only addresses its certificate names (spec §4.2: a lost
host is fenced at them, so a host must not report another's). The chart
runs each computelet with exactly its entry's `storageAddresses` as
`--storage-address`; issue its certificate for the same. `hack/cellpki`
issues a cell's certificates for the kind smoke test (`go run
./hack/cellpki --out DIR --server URL --san IP --host NAME=IP,...`);
production installers issue their own with the same rules
(`internal/cellpki`).

The certificates are read at start: rotating one means replacing its
Secret and restarting the pods that use it. The cell CA bundle
(`--client-ca-file`) is reloaded without a restart.

**The computelets.** One Deployment per `cell.hosts` entry,
`<release>-computelet-<host>`: one replica, `strategy: Recreate`, pinned to
the entry's `node` (and `computelet.nodeSelector`), mounting only its own
host's Secret. A replacement pod started while its predecessor still
terminates (a pod deleted directly) waits for the host lock, an `flock` on
`--host-lock-file` (`/run/ectobase/computelet.lock`, on the host path the
providers' sockets share), before it reconciles anything.

**The broker** reaches the cell with `cell.brokerSecret` through the
ConfigMap `<release>-cell-kubeconfig` and central through
`centralKubeconfigSecret` (required in a cell). It elects its leader on a
Lease in the cell's `ectobase-election`, creates no Namespaces (a cell has
none) and emits no Events.

## Brokers

A broker serves the pool of one cell and talks to central. Run it in the
cell's pool cluster (the usual case: it reaches the cell with
`cell.brokerSecret` and central through `centralKubeconfigSecret`) or in
central, outside its cell (it reaches central in-cluster and the cell
through `cellKubeconfigSecret`, a complete kubeconfig of the cell with the
broker's certificate). Both Secrets hold the kubeconfig under the key
`kubeconfig`; `poolKubeconfigSecret` was renamed `cellKubeconfigSecret`
and fails the render.
Broker names are unique across `brokers[]` and `brokerAccess` (both name
the ServiceAccount `<release>-broker-<name>`; the render fails otherwise):

```yaml
brokers:
  - name: pool-a
    pools: [pool-a]
    centralKubeconfigSecret: central-kubeconfig  # broker in its cell's pool cluster
    # cellKubeconfigSecret: pool-a-cell          # broker in central instead
```

Central's release gives a broker in a pool cluster its identity there:
`brokerAccess: [pool-a]` (central only) creates the ServiceAccount
`<release>-broker-pool-a` and its permissions, but no token: request one
with the TokenRequest API (`kubectl create token`), which expires, and put
it into the kubeconfig Secret next to a kubeconfig that reads it from a
file. The Secret is mounted at `/etc/ectobase/central`, and client-go re-reads a
`tokenFile` every minute, so replacing the token in the Secret renews it
without a restart:

```
# In the cluster the broker reaches (here: central).
kubectl -n ectobase-system create token ectobase-broker-pool-a --duration=168h > token
kubectl config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' | base64 -d > ca.crt
cat > kubeconfig <<EOK
apiVersion: v1
kind: Config
clusters:
  - name: central
    cluster:
      server: https://<central apiserver>:6443
      certificate-authority: /etc/ectobase/central/ca.crt
users:
  - name: broker
    user:
      tokenFile: /etc/ectobase/central/token
contexts:
  - name: central
    context: {cluster: central, user: broker}
current-context: central
EOK
# In the broker's cluster.
kubectl -n ectobase-system create secret generic central-kubeconfig \
  --from-file=kubeconfig --from-file=token --from-file=ca.crt
```

Renew the token before it expires (the cluster caps `--duration` with
the kube-apiserver's `--service-account-max-token-expiration`): create a
new one and replace the Secret's `token` (`kubectl create secret …
--dry-run=client -o yaml | kubectl apply -f -`). A token created with
`kubectl create token` cannot be revoked short of deleting the
ServiceAccount (`helm upgrade` without that `brokerAccess` entry), so keep
its duration short.

An expired token stops the broker: central answers 401, the pool's Lease
in central is no longer renewed, and after `--pool-grace` the pool is
declared Lost and its Machines are fenced. Automate the renewal (for
example with a CronJob) or alert on the broker's 401s.

Central's ectobase API being down (its `ectobase-apiserver`, behind the
APIServices) does not stop the broker, nor keep a restarted one from
starting: the pool Leases are Leases of central's kube-apiserver, and the
broker renews them from the start, as it runs its host scheduler and
hostwatch. It delivers and reflects instances and reports capacity once
central serves the groups it needs (`runtime.ectobase.dev` and
`compute.ectobase.dev`) again; until then it logs `central's
ectobase API is not available yet; the pool Leases are still renewed`
every few seconds, then `attached to central's ectobase API`.

Alternatives: a cluster whose apiserver trusts the other cluster's
ServiceAccount issuer (structured authentication configuration, a JWT
authenticator) lets the broker use a projected token of its own pod with
that audience instead. A non-expiring legacy token Secret
(`kubernetes.io/service-account-token`) works but is not made by the chart:
anyone who can read it has the broker's permissions until it is deleted.

## The computelet

A Deployment per host of the cell ([A cell](#a-cell)), root, host network,
sharing `/run/ectobase` with the providers' per-host agents. Its
`--host-name` and `--storage-address` come from its `cell.hosts` entry (a
lost host is fenced at its storage addresses), `--pool` from `cell.pool`,
and `--cell-kubeconfig` names the mounted cell kubeconfig: the computelet
reaches only the cell, never the pool cluster's kube-apiserver.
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

### Network plugins and placement

The computelet advertises the network plugins of its
`--network-plugin-endpoint` sockets on its Host
(`status.networkPlugins`), and the broker reports each pool's distinct
plugin sets as `MachinePool.status.networkProfiles`. Central places an
instance only on a pool with a profile that realizes every interface, and
the host scheduler binds it only to a host whose plugins realize every
interface within their capacity (`eri.ectobase.dev/capacity`).

Every networkprovider, while it leads, renews a Lease
`network-plugin.<plugin>`, held by its pod (`POD_NAME`, else the
hostname), in its `--provider-lease-namespace`
(`Options.ProviderLeaseNamespace`, default `ectobase-system`). That
namespace must equal the controller manager's `--provider-lease-namespace`,
where central looks for the Lease; a mismatch marks every Pending grant
of the plugin NoProvider. In that namespace the network provider needs a
Role granting `get`, `create`, `update` and `patch` on
`coordination.k8s.io` `leases`. A grant still Pending whose plugin has no
live Lease gets `ProviderAvailable=False/NoProvider`, and its Machine
`NetworkReady=False/NoProvider`.

Known limitations:

- Plugin capacity can be double-booked for a short time after the host
  scheduler's leader changes, the same as CPU and memory: the new leader
  does not know the bindings the old one assumed but its cache does not
  show yet.
- Central has no per-plugin capacity signal. A pool whose profiles fit can
  still have no host with room for the plugin, and the instance then
  waits there with `HostScheduled=False/NoFit`.
- Keep plugin attributes shared across a pool's hosts. An attribute that
  is unique per host (a host name, a serial) makes every host a profile of
  its own: the profiles no longer deduplicate and
  `MachinePool.status.networkProfiles` grows with the pool.
- An interface added to an instance that is already placed and bound is
  not checked against its host's plugins in the current epoch. Placement
  is sticky and the computelet does not hot-plug NICs, so the machine gets the
  interface at its next epoch, whose placement checks every interface.
  Hot-plug of interfaces, like that of volumes, is a follow-up.

## RBAC

In central, the controller manager and brokers get the four ectobase API
groups (all verbs), Leases, events (create, patch) and namespaces (get,
list, watch); none creates namespaces. In a cell the chart grants nothing:
the cell-apiserver authorizes its clients by their certificates (the
broker as a cell controller, each computelet as its host, restricted to
what its bindings give it), and the cell components' ServiceAccounts mount
no token. No component reads Secrets: the kubeconfigs and certificates are
mounted, not read through the API. Narrower rules per component on the ectobase groups are a
follow-up.

## Tests

- `make test-chart`: `helm lint`, renders of the defaults and each
  `ci/*-values.yaml` (central, cert-manager, a cell) validated by
  kubeconform, and the golden files of the central and cell profiles
  (`make chart-golden` rewrites them); also the offline flake check
  `checks.chart`.
- `make test` includes the chart's Go tests (`internal/charttest`,
  `cmd/*/chart_test.go`): they render the chart with `helm template`.
- `make kind-smoke`: central and a cell in kind (etcd's TLS and
  NetworkPolicy, the cell's certificates from `hack/cellpki`, its
  anonymous health paths, the broker through a requested token and its
  election in the cell, the computelet scheduled, certificates kept by
  `helm upgrade`).
- `make test-nix-eri`: the Nix build compiles the working tree's `eri/`
  (the vendor directory holds no copy of it, so editing `eri/` does not
  change `nix/vendor-hash`; after core starts or stops importing an `eri`
  package, run `make vendor-hash`).

## Working across the repositories

The providers require core and its `eri` module from the Go module proxy,
at the commit their `go.mod` pins. `make dev-workspace` (here or in any
provider) writes `../go.work`, which uses the sibling checkouts that exist
(core, `eri`, the three providers; add `apiserver-kit` through
`WORKSPACE_MODULES`), so `go build` and `go test` there use the local core.
No repository tracks it, `GOWORK=off` builds without it, and the Nix builds
(images, `checks.chart`) never see it. Delete `../go.work` to go back.

After core's commit is pushed, `make bump-core REV=<core commit>` in each
provider moves its pin: `go.mod`, `go.sum` (tidied with `GOWORK=off`) and
`nix/vendor-hash`.
