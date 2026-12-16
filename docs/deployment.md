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

Alternatives: a cluster whose apiserver trusts the other cluster's
ServiceAccount issuer (structured authentication configuration, a JWT
authenticator) lets the broker use a projected token of its own pod with
that audience instead. A non-expiring legacy token Secret
(`kubernetes.io/service-account-token`) works but is not made by the chart:
anyone who can read it has the broker's permissions until it is deleted.

## The poollet

A DaemonSet on the hosts (`poollet.nodeSelector`), root, host network
(so that its default `--storage-address` is the host's), sharing
`/run/ectobase` with the providers' per-host agents. `--host-name` defaults
to the node's name. Set `--storage-address` to the host's storage-network
addresses in production (`$(HOST_IP)` is the node's IP).

## RBAC

The controller manager, brokers and poollet get the three ectobase API
groups (all verbs), Leases, events (create, patch) and namespaces (get,
list, watch); only the broker also creates namespaces (in the pool
cluster, for the instances it copies there). None reads Secrets: the
brokers' kubeconfigs and the certificates are mounted, not read through
the API. Narrower rules per component on the ectobase groups are a
follow-up.
