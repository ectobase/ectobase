# Deploying ectobase

Core ships as container images and one Helm chart, `deploy/helm/ectobase`.
The images are built with Nix and tagged with the repository's revision
(a dirty tree's ends in `-dirty`):

```
make images        # build and docker load ghcr.io/ectobase/<binary>:<rev>
make test-images   # run each image's binary with --help
```

## Profiles

One chart serves both kinds of cluster; install it into `ectobase-system`,
the namespace of the hosts' and pools' Leases.

- **Central** (the defaults): etcd, the aggregated apiserver serving
  `compute`, `storage` and `runtime` (`apiserver.groups: all`), the
  controller manager.
- **Pool cluster** (`ci/pool-values.yaml`): `apiserver.groups: runtime`,
  `controllerManager.enabled: false`, `poollet.enabled: true` with the
  pool's `--pool`, `--cpu`, `--memory` and the providers' endpoints, and the
  pool's broker.

```
helm install ectobase deploy/helm/ectobase -n ectobase-system --create-namespace \
  --set image.tag=<rev> [-f my-values.yaml]
```

Every component's `flags` value holds its binary's flags by name, at the
binary's defaults (a test holds them to the binary); `extraArgs` adds
others (the logging flags, the generic apiserver's flags).

## etcd

`etcd.enabled` (default) runs a single-member etcd (StatefulSet, a 1 GiB
PVC of the default StorageClass; `etcd.persistence.enabled: false` uses an
emptyDir). Otherwise set `apiserver.etcdServers`.

## The apiserver's serving certificate

The APIServices need the CA of the apiserver's certificate. One of:
- by default the chart generates a CA and a certificate once, keeps them in
  the Secret `<release>-apiserver-tls`, and reuses them on upgrades;
- `apiserver.tls.existingSecret` (a `kubernetes.io/tls` Secret) with
  `apiserver.tls.caBundle` (base64 PEM of its CA);
- `certManager.enabled: true`: a self-signed cert-manager Issuer issues it
  and cert-manager's CA injector fills in the APIServices.

The apiserver always gets the certificate as files: it cannot write its
own as non-root.

## Brokers

A broker serves pools of one pool cluster and talks to central. Run it in
either cluster: each `brokers[]` entry reaches the cluster it runs in
in-cluster and the other through a kubeconfig Secret (key `kubeconfig`):

```yaml
brokers:
  - name: pool-a
    pools: [pool-a]
    centralKubeconfigSecret: central-kubeconfig  # broker in the pool cluster
    # poolKubeconfigSecret: pool-a-kubeconfig    # broker in central instead
```

The other cluster's release gives the broker its identity there:
`brokerAccess: [pool-a]` creates the ServiceAccount
`<release>-broker-pool-a`, its permissions and its token Secret
`<release>-broker-pool-a-token`. Build the kubeconfig from it:

```
kubectl -n ectobase-system get secret ectobase-broker-pool-a-token -o jsonpath='{.data.ca\.crt}' | base64 -d > ca.crt
token=$(kubectl -n ectobase-system get secret ectobase-broker-pool-a-token -o jsonpath='{.data.token}' | base64 -d)
kubectl config --kubeconfig=kubeconfig set-cluster c --server=https://<apiserver>:6443 --certificate-authority=ca.crt --embed-certs
kubectl config --kubeconfig=kubeconfig set-credentials b --token="$token"
kubectl config --kubeconfig=kubeconfig set-context c --cluster=c --user=b
kubectl config --kubeconfig=kubeconfig use-context c
kubectl -n ectobase-system create secret generic central-kubeconfig --from-file=kubeconfig=kubeconfig   # in the broker's cluster
```

## The poollet

A DaemonSet on the hosts (`poollet.nodeSelector`), root, host network
(so that its default `--storage-address` is the host's), sharing
`/run/ectobase` with the providers' per-host agents. `--host-name` defaults
to the node's name. Set `--storage-address` to the host's storage-network
addresses in production (`$(HOST_IP)` is the node's IP).

## RBAC

The controller manager, brokers and poollet get the three ectobase API
groups, Leases, events, namespaces and `secrets` get. Narrower rules are a
follow-up.
