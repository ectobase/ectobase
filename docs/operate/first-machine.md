---
title: "The first Machine"
description: "A class, a network, a disk and a VM, and how to see that the cell runs it on its own"
---

# The first Machine

At this point central, a cell, its hosts and the providers run. This page checks that once more, creates a
VM, and shows how you see that everything works. The commands use Ceph and evpn from
[Connect providers](providers.md). The last section helps if the VM does not start.

## Check that everything is there

```sh
kubectl --context central get computecell cell-a \
  -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}{"\n"}{end}'
kubectl --context central get computecell cell-a -o jsonpath='{.status.servingProviders}{"\n"}'
```

- `Registered`, `Connected`, `HealthReported`, `Trusted` and `SchedulingReady` are `True`, or central places
  nothing there.
- `RecoveryControllerReady` is `True`, or nobody recovers a VM of a lost host.
- `servingProviders` has the VolumePool `ceph-a` and the NetworkPlugin `evpn.ectobase.dev`.

If something is missing, go back to [Install a cell](cell.md#installing-a-cell) or to
[Check both sides](providers.md#check-both-sides).

## Prepare an image

The VM boots from its first disk, so that has to be filled from an image. ectobase imports images as OCI
artifacts from a registry. Push yours with [oras](https://oras.land), here a qcow2 image that expands to
10 GiB:

```sh
oras push --artifact-type application/vnd.ectobase.disk.v1 \
  --annotation dev.ectobase.disk.virtual-size=10737418240 \
  registry.example.com/disks/ubuntu:24.04 \
  disk.qcow2:application/vnd.ectobase.disk.v1.qcow2
```

The virtual size is the one that `qemu-img info` shows, in bytes. [OCI disk artifacts](../providers/disk-artifact.md)
has all formats.

## Create the VM

1. **Make a MachineClass**, which says how large a VM is. Operators make classes, users pick one:

    ```sh
    kubectl --context central apply -f - <<EOF
    apiVersion: compute.ectobase.dev/v1alpha1
    kind: MachineClass
    metadata:
      name: small
    spec:
      resources: {cpu: "1", memory: 1Gi}
    EOF
    ```

    The host scheduler counts only `cpu` and `memory`. Both must be positive. If an older
    class lists other resources, remove those keys when you update it. Changing the class
    leaves the resources of existing instances as they are.

    `spec.migration` is not set, which allows live and offline moves. If the VM has to leave its host, it
    moves live where [everything involved supports that](live-migration.md), and offline otherwise. With
    `Live` alone it would never move offline.

2. **Make a network, a disk and the VM**, `web.yaml`. All three are in one namespace, that of the tenant:

    ```yaml
    apiVersion: evpn.ectobase.dev/v1alpha1
    kind: Network
    metadata:
      name: demo
      namespace: default
    spec:
      cidr: 10.30.0.0/24            # VMs get their address by DHCP
    ---
    apiVersion: storage.ectobase.dev/v1alpha1
    kind: Volume
    metadata:
      name: web-root
      namespace: default
    spec:
      volumeClassRef: {name: ceph}
      size: 10Gi                    # at least the virtual size of the image
      source:
        image:
          reference: registry.example.com/disks/ubuntu:24.04
          # pullSecretRef: {name: regcred}   # for a private registry
    ---
    apiVersion: compute.ectobase.dev/v1alpha1
    kind: Machine
    metadata:
      name: web
      namespace: default
    spec:
      power: "On"
      machineClassRef: {name: small}
      interfaces:
        - name: net0
          attachment:
            className: evpn
            ref: {apiGroup: evpn.ectobase.dev, kind: Network, name: demo}
      volumes:                      # at least one; the VM boots from the first
        - name: root
          volumeRef: {name: web-root}
    ```

    ```sh
    kubectl --context central apply -f web.yaml
    ```

    The provider reads a pull Secret only in the namespaces of `volumeprovider.secretNamespaces`
    ([Ceph](https://ceph.ectobase.dev/install/helm/#central)).

3. **Wait until it runs.** The import of the image takes most of the time:

    ```sh
    kubectl --context central wait volume/web-root --for=condition=Ready --timeout=10m
    kubectl --context central wait machine/web --for=jsonpath='{.status.state}'=Running --timeout=5m
    kubectl --context central get machineinstances
    ```

    The last command shows in which cell and on which host it is:

    ```
    NAME     ROLE         STATE     CELL     HOST     RESPONSIBLE   AGE
    web.e1   Assignment   Running   cell-a   host-1   cell-a        20s
    ```

## See that the cell runs it on its own

Central picked the cell and lent it a range of **epochs**, the numbers of the VM's runs. From then on the
cell starts, moves and recovers the VM by itself, also while central is away
([A cell and its processes](../how-it-works/cell.md)). There is nothing to switch on. `RESPONSIBLE` above
names the cell, and the objects show it:

| Where | What |
|---|---|
| Machine | `DelegationReady=True/Delegated`. The message has the range of epochs |
| Machine | `LocalEpochsAvailable=True` |
| Machine | `status.executionEpoch`, the epoch that the cell runs, is above `status.epoch` |
| MachineInstance `web.e1` in central | the role `Assignment`, `status.delegation.phase: Active`, and no condition `LocalRecovery` |

With a second host you can watch the cell do it. Drain the first one:

```sh
ectoctl --kubeconfig cell-a-admin.kubeconfig host drain host-1
# or: kubectl --kubeconfig cell-a-admin.kubeconfig patch host host-1 --type=merge -p '{"spec":{"drain":true}}'
```

The VM moves to the other host. `status.executionEpoch` goes up, and `status.epoch` stays. Take the drain
back with `ectoctl … host undrain host-1` (`"drain":false`).

**What stops a cell, and what does not.** A cell that has lost its connection to central goes on, even once
central has [declared it lost](lost-cell.md). `spec.revoked` on its ComputeCell does stop it: central's API
and the providers close to it, so it starts nothing new that needs a volume or an interface.

## If the VM does not start

`ectoctl --context central status web` says what it waits for
([Use ectoctl](../get-started/ectoctl.md)), and `kubectl --context central get machine web -o yaml` has all
conditions. These are the steps that are easily forgotten:

| What you see | What is missing |
|---|---|
| `DelegationReady=False/NoProvider`, and the message names a pool or plugin | the provider does not run. For a volume or interface that is added later, `VolumesReady` or `NetworkReady` has this reason |
| `DelegationReady=False/VolumeUIDMismatch` | the Volume with the UID in `volumeUID`: one with [another UID](volumes.md#another-volume-under-the-name) has its name |
| `DelegationReady=False/ProviderUnavailable` | the provider runs, and its backend does not answer or cannot do what ectobase needs. The message has what its check found |
| `NetworkReady=False/AttachmentNotPrepared` | the network provider waits for something, and the message says for what, such as another Machine that still has the interface. The VM starts by itself once that is gone |
| `HostScheduled=False/Unschedulable`, and the message names a provider that does not serve the cell | the provider has no valid certificate for the cells, or no way to the cell's API. Look at [Check both sides](providers.md#check-both-sides). For evpn, the ComputeCell may lack [its label](https://evpn.ectobase.dev/install/#cells) |
| the Volume is `Ready=False/SourcePullFailed` or `SourceTooLarge` | the image: its address, its pull Secret, or the size of the Volume |
| `HostScheduled=False/ProviderIneligible`, and the message names an address | an address of the host is not in the `hostRanges` of its ComputeCell. The ranges cannot be changed: give the host an address inside of them, or make a new cell |
| `RecoveryControllerReady=False` on the ComputeCell | the cell controller manager. Without it no new Machine starts in the cell, and none is recovered |
| the VM runs, and a drain of its host gets stuck: `LocalRecovery=False/Releasing` on the MachineInstance | with Ceph, the certificate of the host's volume plugin ([Release statements](certificates.md#release-statements)) |

`DelegationReady=False/DelegationPreparing` is normal for a moment. If it stays, the message names the volume or
interface that its provider has not accepted, and why.

[Provider readiness and placement](providers.md#provider-readiness-and-placement) has every reason of
`HostScheduled`, and [Machines that wait](machines.md) and [Volumes that wait](volumes.md) go on from there.
