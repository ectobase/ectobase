---
title: "Install overview"
description: "What gets installed where, in which order, and where the images and charts come from"
---

# Install overview

This page and the ones after it take you from empty Kubernetes clusters to a running VM. It says
what gets installed where, what you need before you start, and where the images and charts come
from. To only look at ectobase, start [the environment for one computer](../get-started/try-it.md)
instead.

## What gets installed where

| Where | What you install | From |
|---|---|---|
| central's Kubernetes | central: the ectobase API and its controllers | the chart `ectobase` |
| | the central half of each provider for disks and networks | the provider's chart |
| the Kubernetes of each cell | the cell: its own API server, its controllers, and a computelet for each host | the chart `ectobase` again, with other values |
| | the machine runtime and the host half of each provider | the providers' charts |

The hosts, on which the VMs run, are nodes of the cell's Kubernetes. Central and a cell can share one
Kubernetes for a test, in different namespaces. The cell then goes down with central.

## The order

1. [Install central](central.md).
2. [Install a cell](cell.md): register it, let it join central, install the chart, configure it.
3. [Certificates](certificates.md): with cert-manager there is nothing to do here. Read it if you use a
   PKI of your own.
4. [Set up the hosts](hosts.md): install the machine runtime.
5. [Connect providers](providers.md) for disks and networks.
6. [Create the first Machine](first-machine.md).

A cell takes no work before step 5 is done, and its conditions say what is missing.

## What you need

- **A Kubernetes for central**, 1.33 or later, in which you can set flags of the kube-apiserver
  ([What central's Kubernetes needs](central.md#central-requirements)). Many managed offerings do not
  allow that.
- **A Kubernetes for each cell.** Its hosts are Linux nodes on x86_64 with KVM. Have one more node that
  is no host, for the cell's control plane.
- **A default StorageClass** in both, for etcd (a volume of 4 GiB), or
  [an etcd of your own](#etcd).
- **A network plugin that enforces NetworkPolicies** in both. The chart protects etcd with one.
- **[cert-manager](https://cert-manager.io/docs/installation/)** in both, or
  [a PKI of your own](certificates.md#with-a-pki-of-your-own). These pages use cert-manager.
- **Storage and a network** that a provider supports, for example a Ceph cluster.
- **On your computer**: `kubectl`, Helm, `openssl`, and a checkout of the
  [ectobase repository](https://github.com/ectobase/ectobase) for the scripts in `hack/`.

The commands use these names. Replace them with yours:

| Name | What it stands for |
|---|---|
| `central` | the kubectl context of central's Kubernetes, as an administrator |
| `cell-a` | the kubectl context of the Kubernetes that the cell runs in, and the name of the cell |
| `ectobase`, `ectobase-system` | the Helm release and its namespace, in both |

Keep the namespace `ectobase-system` for central: the providers renew their Leases there. A cell can use
another one. The commands then need it too, and so does `cell-join.sh` (`--namespace`).

## Where the images and charts come from

!!! note "There is no release yet"
    The first release will publish the images and the charts. Until then,
    [build them from source](#build-from-source).

### From a release

| What | Where |
|---|---|
| the images | `ghcr.io/ectobase/<name>:vX.Y.Z` |
| the chart | `oci://ghcr.io/ectobase/charts/ectobase` |

```sh
helm install ectobase oci://ghcr.io/ectobase/charts/ectobase --version X.Y.Z ...
```

Check out the tag of the same release for the scripts in `hack/`. The charts of the providers have
releases of their own.

### Build from source

You need [Nix](https://nixos.org/download/) with flakes, and Docker. In a checkout of the repository:

```sh
make images        # builds the images and loads them into Docker
make test-images   # runs each image once, and prints its name and tag
```

The images are named `ghcr.io/ectobase/<name>:<revision>`, where the revision is that of the checkout.
The chart does not know it, so set it with every `helm` command:

```sh
TAG=$(nix eval --raw .#image-ectobase-apiserver.imageTag)
helm install ectobase deploy/helm/ectobase --set image.tag=$TAG ...
```

Then bring the images to the nodes: push them to a registry of yours and set `image.registry`, or load
them into the nodes (`kind load docker-image`). Each provider's repository builds its images and has its
chart in `deploy/helm/` in the same way.

!!! warning "Commit before you build"
    With uncommitted changes the tag ends in `-dirty` and stays the same however the checkout changes. A
    node keeps the image that it has under that tag. Load the new image and restart the pods:
    `kubectl -n ectobase-system rollout restart deployment,statefulset`.

The commands on the next pages install the chart from a checkout, `deploy/helm/ectobase`. With a release
write `oci://ghcr.io/ectobase/charts/ectobase --version X.Y.Z` in its place, and leave `image.tag` out.

## One chart for central and for a cell { #profiles }

`apiserver.mode` decides what the chart installs:

| | `central`, the default | `cell` |
|---|---|---|
| API server | behind the kube-apiserver of its Kubernetes; serves `compute`, `storage`, `networking` and `runtime` | on its own, at an address of its own; serves the cell's part of `runtime` |
| Controllers | the controller manager | the cell agent, the cell scheduler, the cell controller manager |
| Hosts | none | a computelet for each entry of `cell.hosts` |
| Besides | the namespaces `ectobase-cells` and `ectobase-providers`, and the cells' rights | |
| etcd | its own | its own |

What applies to every component:

- **`flags`** holds the flags of the program by their names, each at the program's default. Set them
  there. `extraArgs` adds others, for example those for logging. [Chart values](../reference/chart.md)
  explains every value, and [Command line](../reference/cli/index.md) every flag.
- **`resources`** has requests and a memory limit. Size them for your load.
- Every pod runs with the seccomp profile `RuntimeDefault`.
- The controllers have probes on the port of `--health-probe-bind-address`: `/healthz` for liveness,
  `/readyz` for readiness. The API servers have `/livez` and `/readyz`.
- No liveness probe asks another server: a restart brings none back. While its API server is away, a
  controller that led ends once, as it cannot renew its lead, and then waits for the server. An API server
  that runs waits for its etcd. Some programs end if a server is away when they start: an API server
  without its etcd, that of central also without the kube-apiserver, and a computelet without its cell.
  The kubelet starts them again, at last every five minutes.

## etcd

Every API server has an etcd of its own. By default the chart runs it: one member, with a volume of
4 GiB.

- **Its image.** `etcd.image` is the official `registry.k8s.io/etcd`, by tag and digest. It does not follow
  `image.registry`. If your nodes pull from a registry of yours, copy it there and set `etcd.image`.
- **Its space.** At `etcd.quotaBackendBytes` (2 GiB) etcd raises an alarm and refuses writes, so that its
  volume does not fill up. If you raise it, raise `etcd.persistence.size` too, and keep the quota below
  it.
- **Who can reach it.** etcd serves only TLS, and only clients with a certificate of its CA. A
  NetworkPolicy lets only the API server's pods connect to port 2379. Port 2381 serves health and metrics
  for the probes.
- **Its certificates.** The chart makes the CA, etcd's certificate (`<release>-etcd-tls`) and the API
  server's (`<release>-etcd-client-tls`) once, and keeps them on upgrades. To use your own, set both
  `etcd.tls.existingSecret` and `apiserver.etcdTLS.existingSecret`. Each Secret has `tls.crt`, `tls.key`,
  and in `ca.crt` the CA of the other side.

!!! danger "Never run without persistence outside of tests"
    With `etcd.persistence.enabled: false` a new pod starts with an empty database.

**An etcd of your own.** Turn the chart's off (`etcd.enabled: false`), set `apiserver.etcdServers` to its
HTTPS addresses, and `apiserver.etcdTLS.existingSecret` to the Secret with the client certificate and
the CA of etcd's serving certificate. The chart rejects HTTP addresses and a missing client Secret.

Back up every etcd. [Restore a database](restore.md) says what to do after a loss.
