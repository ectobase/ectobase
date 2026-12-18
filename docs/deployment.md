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
pods (`kubectl -n ectobase-system rollout restart deployment,statefulset,daemonset`).
Commit before building images meant to last.

## Profiles

One chart serves both kinds of cluster; install it into `ectobase-system`,
the namespace of the hosts' and pools' Leases.

- **Central** (the defaults): etcd, the aggregated apiserver serving
  `compute`, `storage` and `runtime` (`apiserver.groups: all`), the
  controller manager.
- **Pool cluster** (`ci/pool-values.yaml`, which also supplies certificate
  Secrets for the golden file: leave those out to have them generated):
  `apiserver.groups: runtime`, `controllerManager.enabled: false`,
  `computelet.enabled: true` with the pool's `--pool`, `--cpu`, `--memory` and
  the providers' endpoints, and the pool's broker.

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

The APIServices need the CA of the apiserver's certificate. One of:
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

## Brokers

A broker serves pools of one pool cluster and talks to central. Run it in
either cluster: each `brokers[]` entry reaches the cluster it runs in
in-cluster and the other through a kubeconfig Secret (key `kubeconfig`).
Broker names are unique across `brokers[]` and `brokerAccess` (both name
the ServiceAccount `<release>-broker-<name>`; the render fails otherwise):

```yaml
brokers:
  - name: pool-a
    pools: [pool-a]
    centralKubeconfigSecret: central-kubeconfig  # broker in the pool cluster
    # poolKubeconfigSecret: pool-a-kubeconfig    # broker in central instead
```

The other cluster's release gives the broker its identity there:
`brokerAccess: [pool-a]` creates the ServiceAccount
`<release>-broker-pool-a` and its permissions, but no token: request one
with the TokenRequest API (`kubectl create token`), which expires, and put
it into the kubeconfig Secret next to a kubeconfig that reads it from a
file. The Secret is mounted at `/etc/ectobase/central` (or
`/etc/ectobase/pool` for `poolKubeconfigSecret`), and client-go re-reads a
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

A DaemonSet on the hosts (`computelet.nodeSelector`), root, host network,
sharing `/run/ectobase` with the providers' per-host agents. `--host-name`
defaults to the node's name and `--storage-address` to the node's IP
(`$(HOST_IP)`); set `computelet.flags.storage-address` to the host's
storage-network addresses in production (a lost host is fenced at them).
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
namespace must equal the controller manager's `--pool-lease-namespace`,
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

The controller manager, brokers and computelet get the three ectobase API
groups (all verbs), Leases, events (create, patch) and namespaces (get,
list, watch); only the broker also creates namespaces (in the pool
cluster, for the instances it copies there). None reads Secrets: the
brokers' kubeconfigs and the certificates are mounted, not read through
the API. Narrower rules per component on the ectobase groups are a
follow-up.

## Tests

- `make test-chart`: `helm lint`, renders of the defaults and each
  `ci/*-values.yaml` (central, cert-manager, pool) validated by
  kubeconform, and the golden files of the central and pool profiles
  (`make chart-golden` rewrites them); also the offline flake check
  `checks.chart`.
- `make test` includes the chart's Go tests (`internal/charttest`,
  `cmd/*/chart_test.go`): they render the chart with `helm template`.
- `make kind-smoke`: central and a pool cluster in kind (etcd's TLS and
  NetworkPolicy, the broker through a requested token, the computelet
  scheduled, certificates kept by `helm upgrade`).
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
