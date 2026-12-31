---
title: "Hosts"
description: "Prepare a host, install its machine runtime, and what the computelet does there"
---

# Hosts

A host is a node of the cell's Kubernetes that runs VMs. The cell's chart has put a **computelet** on it, the
agent that carries out what the cell decides. What it lacks is a **machine runtime**, the provider that
starts the VMs. The first two sections add it. The rest helps when a host takes no VMs, or when you replace
one.

## Prepare the nodes

Each host needs:

- Linux on x86_64 with KVM: `/dev/kvm` exists.
- systemd on cgroup v2, with a D-Bus system bus. The VMs run in units of the host's systemd, so that they
  outlive every pod.
- a disk that keeps `/var/lib/ectobase` across reboots. The computelet has its
  [journal](#activation-needs-an-allocation) there.
- a fixed address in the storage network, one that `cell.hosts` names.
- the label and the taint from [Install a cell](cell.md#installing-a-cell), step 1.

The providers add their own needs: kernel modules, a kernel version for evpn, a file system for local disks.
Their guides have them, [cloud-hypervisor's](https://cloud-hypervisor.ectobase.dev/install/#hosts)
for the machine runtime.

## Install the machine runtime

These steps use the [Cloud Hypervisor provider](https://cloud-hypervisor.ectobase.dev/install/).
Its guide has more on each of them.

1. **Write the values**, `cloud-hypervisor.yaml`. The hosts are the same as in `cell.hosts`:

    ```yaml
    machineruntime:
      hosts:
        - {name: host-1, node: worker-1}
      nodeSelector: {ectobase.dev/host: "true"}
      tolerations:
        - {key: ectobase.dev/host, operator: Exists, effect: NoSchedule}
    ```

    For VMs with [local ephemeral disks](https://local-ephemeral.ectobase.dev/install/) also set
    `machineruntime.flags.vm-writable-paths` to `/var/lib/ectobase/local-ephemeral/disks`. The runtime waits
    while that directory is missing on its host.

2. **Install its chart**, in a checkout of the provider's repository, into the namespace of the cell's
   release. With images that you built, add `--set image.tag=<its revision>`.

    ```sh
    helm --kube-context cell-a install cloud-hypervisor \
      deploy/helm/ectobase-provider-cloud-hypervisor -n ectobase-system -f cloud-hypervisor.yaml
    ```

3. **See that the host is Ready**:

    ```sh
    kubectl --kubeconfig cell-a-admin.kubeconfig wait host/host-1 --for=condition=Ready --timeout=5m
    kubectl --context central wait computecell/cell-a --for=condition=SchedulingReady --timeout=5m
    ```

    If the host is not Ready, its condition says why:
    `kubectl --kubeconfig cell-a-admin.kubeconfig get host host-1 -o yaml`. `ectoctl … host list` shows all
    hosts. A message that nothing answers
    at a socket mostly means that `computelet.flags.machine-runtime-endpoint` of the cell is not
    `unix:///run/ectobase/eri/machine.sock`.

Now [connect the providers](providers.md) for disks and networks. No VM starts before that, as each needs a
disk.

## The computelet

There is one pod for each entry of `cell.hosts`. It runs as root on the host network, and shares
`/run/ectobase` with the providers' pods on the host. It talks only to the cell's API server, never to the
kube-apiserver of the Kubernetes that it runs in. Every Host in the cell belongs to the cell.

It looks at each machine every `--resync-interval` (10 seconds). While a machine leaves the host in a live
migration, it looks every `--migration-poll-interval` (500 milliseconds). The traffic of a migrated machine
goes to the old host until the computelet has seen that the migration succeeded, so this interval decides
how long that takes.

**Disks in use.** On a running VM the computelet [repeats staging](../how-it-works/computelet.md#when-it-stages-a-disk-again)
of unchanged disks on the first pass after `--restage-interval` (1 minute). This also sets when
it can repeat `CreateMachine`. A failure that shows only in an answer to one of these calls, such
as a disk cut off at the backend, can take that long plus the wait for the pass and the calls to
show up. Fencing itself does not wait for this. Set `computelet.flags.restage-interval` in the
chart to the resync interval to check on every regular observation. A shorter interval costs
more plugin calls and writes to the host's journal. A change to a grant still gets checked at
once, and the interval never gives up a disk.

**Requests to the cell.** A computelet may send 100 requests a second with a burst of 200 for each kind of
object. On hosts with hundreds of disks it has to read many grants when a disk moves. A low limit makes
these reads wait. A higher limit on many hosts at once can put more load on the cell's API server.

Set `computelet.flags.cell-api-qps` and `computelet.flags.cell-api-burst` together. The burst must be at
least the rate. If you have set only the burst to less than 100, set the rate too before you upgrade. To
keep the former limits, set the rate to 20 and the burst to 40.

Set `computelet.priorityClassName`, for example to `system-node-critical`, so that Kubernetes does not evict
the computelet before other pods on the host. [The reference](../reference/cli/ectobase-computelet.md) has all
its flags.

## Consoles

A user can open the serial console of a VM with [`ectoctl console`](../get-started/ectoctl.md#open-its-console). It is
off at first. To switch it on in a cell:

1. **Give the hosts a port** in the values of the cell's release, and upgrade it:

    ```yaml
    computelet:
      consolePort: 9444
    ```

    The cell-apiserver connects to this port at each node's address, so a firewall has to let it through. Nobody
    else gets anything there. The computelets restart, and the VMs run on.

2. **Let central reach the cell's API**, at the `cell.server` of its values. If you set `cell.networkPolicy`, add
   central's addresses to `providers`. If users are to use only the cell's own API, leave this out.
3. **With a PKI of your own**, issue three certificates as the tables say: [the cell-apiserver's and the
   hosts'](cell.md#certificates) now need both kinds of authentication, and central needs [its
   own](certificates.md#centrals-certificate-for-consoles). cert-manager does it by itself.
4. **Give the right** to those who may open consoles ([Access rights](rbac.md#what-a-tenant-may-have)).

See that a host has it: `kubectl --kubeconfig cell-a-admin.kubeconfig get host host-1 -o
jsonpath='{.status.consoleAddress}'`.

| What `ectoctl console` says | What to do |
|---|---|
| consoles are off in this cell | do step 1 |
| the cell cannot be reached | do step 2 |
| the host cannot be reached | open the port between the cell-apiserver and the node |
| central's own certificate is not valid | look at the `Certificate` `ectobase-central-console` in `ectobase-providers` |
| the machine runtime of the host has no console | use another machine runtime: this one does not have it |

An API server has at most 500 sessions at once (`--console-limit`, in `apiserver.extraArgs`), and refuses more. Each
ends after one hour, and `ectoctl` opens it again.

What a machine runtime keeps of the output, and how much input it takes, is in its guide:
[cloud-hypervisor](https://cloud-hypervisor.ectobase.dev/operate/#console).

## When the machine runtime counts as down

The computelet probes the machine runtime and the plugins, much as a kubelet probes a container. After a few
failed probes in a row the host is not `Ready`, or the plugin not `ready`, and the first one that passes makes
it ready again. So a plugin can restart without closing its host.

**The Lease does not wait for that.** It is renewed only after a probe that the runtime passed. Once it has run
out and the grace period is over, the host is [lost](cell.md#when-a-host-is-lost-and-when-it-is-back), whatever
the threshold is.

| Flag | Default | Meaning |
|---|---|---|
| `--probe-period` | `0s`: a quarter of `--lease-duration`, so 10s | how often it probes, and renews the Lease if the runtime passes |
| `--probe-timeout` | `0s`: `--probe-period`, so 10s | how long an endpoint may take to pass |
| `--probe-failure-threshold` | `3` | how many probes in a row have to fail before the host is not `Ready`, or the plugin not `ready`. With `1` the first failure counts |
| `--runtime-stall-threshold` | `3` | how many `ListMachines` calls in a row must run into `--call-timeout` before the host is not `Ready` although the runtime passes the probe |

`--probe-period` and twice `--probe-timeout` together have to be shorter than `--lease-duration`. Otherwise
the computelet does not start: it probes the runtime first and then the plugins, and the Lease could run
out between two renewals.

**A broken plugin shows after the threshold**, by default within 30 seconds. A VM that is placed there before
waits: the computelet calls nothing that failed its last probe, and looks again until it passes. To have it show
earlier, lower the threshold or the period.

**Some failures count at once:** another plugin or runtime at the same socket, and one that ectobase cannot use, as
its contract version or its services are not the right ones. After its own start, the computelet counts nothing as
ready before it has passed once. What a provider's controller reports about a host is no probe, and counts at
once too.

**One VM does not make a host fail.** Only calls about the whole runtime count. A call about one VM that hangs
holds that VM, and closes the host for new VMs only if it may bring something that the host's record does
not count ([the rule](repair-host.md#a-call-that-holds-only-its-vm)). So if every call about a VM hangs while
the probe and `ListMachines` are answered, the host stays `Ready`. Each VM then says so in its own `Ready`
condition, unless its guest runs already. The same goes for a plugin: only its probe says whether it is
ready. The computelet works on one VM at a time, so while calls hang, the other VMs of the host wait up to
`--call-timeout` for each.

## A host's plugins

**The machine runtime** has one fixed socket (`--machine-runtime-endpoint`). While it has machines, no other
runtime can take its place: the computelet keeps the name of the runtime in its journal. If another one
serves the socket, the host is not Ready and names both, and the computelet asks the
runtime for nothing and lets go of nothing. Let the first runtime serve the socket again, or treat the host as lost
([Confirming that a lost host is off](remove-host.md#confirming-that-a-lost-host-is-off)). To change a host's
runtime, drain the host first.

**The network and volume plugins** put their sockets into `--plugin-dir` (`/run/ectobase/plugins`). The
computelet looks there at every heartbeat, and each socket says which plugin it is and what it serves. So you
add or remove a plugin without a change to the computelet. Put nothing else into that directory.

The Host lists the plugins in `status.networkPlugins` and `status.volumePlugins`. One that
[fails its probes](#when-the-machine-runtime-counts-as-down) stays there with `ready: false`. One that never
answered is not listed, and one whose socket is gone goes after as many probes. The conditions `NetworkPluginsReady`
and `VolumePluginsReady` say what is wrong. They do not change the Host's `Ready`:

| Reason | Meaning |
|---|---|
| `PluginUnavailable` | a plugin does not answer, or is not ready |
| `DuplicatePlugin` | two sockets report the same plugin name. Neither is used |
| `AmbiguousDriver` | two volume plugins list the same driver. No volume of that driver is staged on the host |

### How plugins decide where a Machine can run

The cell reports to central which sets of ready network plugins its hosts have
(`ComputeCell.status.networkProfiles`). Central places a Machine only in a cell with a set that serves every
interface. The cell then chooses a host whose ready plugins serve every interface, have room for them
(`eri.ectobase.dev/capacity`), and serve the driver of every volume. A plugin that reports no capacity, or 0,
counts as unlimited and shows `unlimited: true`.

Limits to know:

- **Central does not know how much room a plugin has.** A cell can fit and still have no host with room. The
  instance then says `HostScheduled=False/NoFit`, and the cell gives the Machine back to central, which tries
  the next cell, if the cell reaches central.
- **The sets do not prove that one host has everything** that a Machine asks for at once. The cell then
  reports the Machine as not placed.
- **Give a plugin no attribute that differs from host to host**, such as a host name or a serial number. Each
  host would then have a set of its own, and the ComputeCell's status would grow with the cell.
- **An interface that is added to a running VM** needs a slot on the VM's host. Without one the VM runs on without
  the interface, and a drain moves it offline.
- After a change of the scheduler's leader, a plugin's room can be given out twice for a short time, as can
  CPU and memory.

## Host incarnations and retiring a host's credential

Each registration of a host is an **incarnation** with a UID of its own. If a Host is deleted, its computelet
registers it again as a new incarnation, which sees nothing of what the old one had. That a Host is deleted
does not say that its VMs are off the network: nobody else gets an interface that they had before a Fence
cut it off. A Host that is [deleted by force](remove-host.md#removing-a-host) counts as lost at once, and is
gone only when what it had is cut off.

A host's certificate proves only its name. The cell cannot tell apart two machines with valid certificates
for one name. So retire the old certificate when you replace a machine, or take one out of service:

1. **Keep the old certificate**, and have a new one issued. With cert-manager:

    ```sh
    kubectl --context cell-a -n ectobase-system get secret ectobase-hypervisor-<host> \
      -o jsonpath='{.data.tls\.crt}' | base64 -d > old-cert.pem
    cmctl --context cell-a renew ectobase-hypervisor-<host> -n ectobase-system
    ```

    Wait until the `Certificate` is Ready. The certificate from the renewal before may still be valid too.
    Keep every one that the host's `CertificateRequest`s have in `status.certificate`, except the newest.

2. **[Retire](#retire-a-certificate) each of the old ones.**

3. **Only then [delete the Host](remove-host.md#removing-a-host).** The cell refuses that while something
   still depends on it. If the old machine does not come back, go on with
   [After a host is gone for good](cleanup.md#after-a-host-is-gone-for-good): no other machine gets a VM
   under the old name while the old Lease is there.

### Retire a certificate

This makes one cell refuse the certificate of a host or of a provider. A renewed certificate is another one,
and is not affected.

1. As [a cell admin](cell.md#become-a-cell-admin), run

    ```sh
    export KUBECONFIG=cell-a-admin.kubeconfig
    export HOSTING_KUBECONFIG=<kubeconfig of the Kubernetes that the cell's pods run in>
    hack/cell-retire-credential.sh old-cert.pem "<reason>"
    ```

    It creates a `RevokedHostCredential`, whose name is the fingerprint of the certificate, `sha256-…`. Set
    `HOSTING_CONTEXT` if it is not the current context, and `CELL_APISERVER_NAMESPACE` if the cell is not in
    `ectobase-system`. The script needs `jq` and `openssl`.

2. Wait for `complete`. The script asks every replica of the cell-apiserver, through a forwarded port, whether it
   refuses the certificate now. If it ends with an error instead, the certificate may still be good at one of
   them: run it again before you go on.

From then on the cell refuses the certificate. The open watches of a host have ended, and those of a provider
go on until their connection ends. The `RevokedHostCredential` can be deleted once the certificate has
expired (`spec.notAfter`, plus the cell's `maxClockSkew`), and no earlier.

## Activation needs an allocation

The cell scheduler keeps a `HostAllocation` for each incarnation of a host: what the host offers, and one entry
for each instance that it placed there. The computelet starts nothing that is not on it. It compares the
Machine, the epoch, the resources and, for an interface, the plugin.

The computelet can attach an interface while it waits for a disk to be authorized, before it creates
the VM. The interface already takes one slot. If the bound instance holds the matching grant and slot,
the inventory counts it only once. An attachment that neither a VM on the record nor a held slot explains
appears in `Host.status.inventory.foreignAttachments`. Each such interface takes another slot on its plugin.

| Needs an entry | Never needs one |
|---|---|
| `CreateMachine` of a machine that the host does not have, `Attach` of a new interface, `Stage` of a new volume, `UpdatePower` from off to on, `PrepareMigration`, every `Promote` | stopping a VM, `Detach`, `Unstage`, `DeleteMachine`, taking over what the host already has, a source's `Migrate` and `CancelMigration` |

If the computelet refuses, the instance says so in `Ready=False`. For a volume that was added to a VM that runs it
says so in the message of `Ready=True/VolumeNotPlugged`, and for an interface in that of
`InterfacesPlugged=False/InterfaceNotPlugged`:

| Reason | Meaning | What to do |
|---|---|---|
| `AllocationMissing` | there is no record, it is of another incarnation, or the entry is missing or differs | mostly it passes by itself. If it stays, see [Repairing an inconsistent host](repair-host.md#repairing-an-inconsistent-host) |
| `AllocationQuarantined` | the record is in quarantine because of the host's inventory, or has `restorePending` | wait until the host's inventory clears it, or resolve what it reports ([Repair a host's records](repair-host.md)) |
| `Overcommitted` | the record is over its capacity. Nothing new starts | free capacity, or wait until instances have moved away |
| `WaitingForAuthorization` | the volume provider has not authorized this host for a volume yet | mostly it passes by itself. If it stays, the message says why, as do the Machine's `VolumesAuthorized` and `InstanceReady` ([A volume that is not authorized](volumes.md#a-volume-that-is-not-authorized)) |

A live migration that is committed can still end on a target whose record is `Overcommitted`, or in
quarantine with a matching entry.

**A deleted Host takes its record with it.** The new incarnation starts with an empty one. A host that had VMs
and was not restarted since takes none until it is
([A host whose generation has ended](repair-host.md#a-host-whose-generation-has-ended)).

**The journal** (`--journal-dir`, `/var/lib/ectobase/computelet/journal`) records each such call before the
computelet makes it. It has to survive a reboot. The chart sets it up once for each host. The host also
reports what its runtime really has (`Host.status.inventory`). A machine that nothing on the record explains
keeps the host in quarantine until an operator removes it. So does a call that may have made one, until its
outcome is known. See
[Uncertain operations and foreign machines](repair-host.md#uncertain-operations-and-foreign-machines).
