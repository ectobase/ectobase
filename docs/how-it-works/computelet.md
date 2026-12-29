---
title: "The computelet and ERI"
description: "The agent on each host, and the contract through which it drives machines, disks and networks"
---

# The computelet and ERI

The computelet is the agent on each host. It makes the host run exactly the VMs that its cell bound to
it. It does none of the work on machines, disks and networks itself, but calls providers through the
**ectobase runtime interface (ERI)**, a gRPC contract. Read this page to understand a host, or before
you write a provider. How to configure and operate a computelet is in
[Hosts and the computelet](../operate/hosts.md).

## What the computelet does

```mermaid
flowchart TB
  api["cell-apiserver"]:::cell
  c["computelet"]:::host
  j["journal on the host's disk"]:::neutral
  m["machine runtime<br/>such as Cloud Hypervisor"]:::neutral
  n["network plugins<br/>such as evpn"]:::neutral
  v["volume plugins<br/>such as Ceph"]:::neutral
  api -->|"executions and grants<br/>of this host"| c
  c -->|"observed state"| api
  c -->|"calls before their outcome"| j
  c -->|"ERI"| m
  c -->|"ERI"| n
  c -->|"ERI"| v
  classDef cell fill:#CFF1EC,stroke:#0D8A88,color:#042D31
  classDef host fill:#DCE9F5,stroke:#3F6E9A,color:#042D31
  classDef neutral fill:#EEF3F3,stroke:#647F84,color:#042D31
```

It compares what the cell wants with what the machine runtime has, and makes the calls in between:

- **To start a VM** it attaches the interfaces, stages the volumes, and creates the machine with these
  devices. To end one it goes the other way round.
- **It observes** each machine every 10 seconds, as ERI has no watch, and reports its state.
- **It reports the host**: its size, its plugins and what the runtime holds. It renews the host's Lease
  every 10 seconds, as long as the machine runtime answers.
- **It asks for a recovery** if a VM ended by itself and stays so for 30 seconds: `RecoveryRequested=True`
  with the reason `Terminated`. The cell then ends the epoch and starts the next one, perhaps on the same
  host. The computelet never starts such a VM again on its own.

It calls the cell and nobody else, with a certificate that names its host. It sees only the executions and
grants that are bound to its host, and writes only its own reports. It cannot give itself a VM, change
what a VM should be, or read what another host has.

## What happens while it is away

The VMs belong to the machine runtime. They run on while the computelet restarts, is upgraded or cannot
reach its cell. When it is back, it finds them in the runtime and goes on with them. It creates none
again.

It keeps no copy of its work on disk. After a restart it does nothing until it has read from the cell what
the host should run. That something is missing in an answer is no order to stop a VM: a VM ends when the
cell deletes its execution, or changes what it should be.

While it cannot renew its Lease, its cell cannot tell it from a dead host. Once the Lease has run out and the
grace period is over, the cell counts the host as lost and
[recovers its VMs elsewhere](failure.md#what-happens-when-a-host-is-lost).

## What the journal is for

A call can have an effect although its answer got lost. So before each call that brings something onto the
host, the computelet writes down what it is about to do, and afterwards how it ended. The journal is on the
host's disk (`--journal-dir`, `/var/lib/ectobase/computelet/journal` by default) and must survive a reboot.

When a caller supplies [guest user data](../reference/eri/machine-runtime.md#machinespec-user_data)
to `CreateMachine`, the computelet session withholds the runtime's error text from the caller
and from the journal. This includes errors from checking whether the call made a machine.
A message could quote just one line, such as a join token. The code and the ERI reasons used
to decide what to do next still reach the caller. The computelet itself currently leaves user
data empty.

If the outcome is not known, it depends on the operation:

- The provider lists it in `eri.ectobase.dev/safe-retry`: the computelet repeats the call, and the answer
  settles it.
- It may have made a VM that nobody counts: the host takes nothing new until the outcome is known.
- Any other: only that VM waits.

[Uncertain operations](../operate/repair-host.md#uncertain-operations-and-foreign-machines) says what an
operator does with an entry that does not settle.

## When it stages a disk again

The computelet looks at a running VM more often than it repeats `Stage` for all its disks.
On each pass it still checks the grant in the cell, past the cache. If the machine has the
exact attachment and the grant and volume plugins are unchanged, the computelet can leave that
disk alone. This saves the call to the plugin and the journal writes around it. It keeps only
the grant versions and which set of plugins it saw in memory. It keeps no credential or device
for the next pass.

All disks of a VM come due together, after one minute by default. A change to one disk brings
that disk forward and leaves the others due at the same time as before. After a restart, after
the computelet sees a plugin go and come back, or with an unanswered call of this VM, it tries
the full sequence again. A start, a power-on and a live move still need their own checks. Even
a repeat of `CreateMachine` needs every disk staged in that pass, as the machine may have gone
away since the computelet read it.

## What must be true before something starts

Before it calls `Attach`, `Stage`, `CreateMachine`, a power-on, `PrepareMigration` or `Promote`, the
computelet reads its execution anew from the cell-apiserver, past every cache. It goes on only if

- the host's allocation record has an entry for this execution, by its UID and epoch
- the execution has a role that it knows, and at least one volume
- every grant is Ready, at this epoch and of this execution
- each volume is authorized for exactly this registration of the host and this binding. It checks that
  again right before the machine starts. Until then the execution says
  `Ready=False/WaitingForAuthorization`

A volume or an interface that was added to a VM that runs needs the same before it is staged or attached. If something
is missing, only that device waits, and the execution stays Ready ([a guest and its disks do not match](../operate/volumes.md#a-volume-grant-that-was-deleted-by-hand)).

Then the computelet calls `AttachVolume` or `AttachInterface`. It does so only if the machine runtime promises that the call
may be repeated (`eri.ectobase.dev/safe-retry`), and never while the VM migrates. Without an answer it repeats the same
call until there is one, and until then the VM does not migrate live. To take a volume away it always calls
`DetachVolume` before `Unstage`, also for one that the runtime does not list: the guest could have it all the same.
An interface is detached from the network after `DetachInterface`, at the latest after 10 seconds, unless the call that
plugs it has no known outcome: then only an answered `DetachInterface` ends the wait.

Central is not asked for any of this. To keep a VM that runs, to find it again and to clean up need no
check, and a disk in use stays when its authorization goes.
[Hosts and the computelet](../operate/hosts.md#activation-needs-an-allocation) has the reasons that a refused
call shows.

## What ERI consists of

The [protobuf definitions](https://github.com/ectobase/ectobase/blob/main/eri/proto/ectobase/eri) and the
[conformance suites](https://github.com/ectobase/ectobase/blob/main/eri/conformance) are the reference. Each
service is in a package `ectobase.eri.<package>.v1alpha1`.

| Service | Who calls whom, and for what | Calls |
|---|---|---|
| Identity | every endpoint has it: who it is, what it can do, and whether it is ready | `GetInfo`, `Probe` |
| MachineRuntime | the computelet calls the hypervisor provider on its host, to run VMs | `CreateMachine`, `GetMachine`, `ListMachines`, `UpdatePower`, `DeleteMachine`, `AttachInterface`, `DetachInterface`, `AttachVolume`, `DetachVolume`, `PrepareMigration`, `Migrate`, `CancelMigration`, `Promote`, and `Console` as a stream. The computelet does not call `AttachInterface` and `DetachInterface` yet: a VM gets all its interfaces when it is created |
| NetworkPlugin | the computelet calls the network provider's part on its host, for a device. Each request names the host | `Attach`, `Promote`, `Detach` |
| NetworkRuntime | the [network provider library](https://github.com/ectobase/ectobase/blob/main/pkg/networkprovider/doc.go) calls the authority of the network: to lend a subject to a cell, to announce it, to move it, to cut it off, and to ask how well each host is | `Delegate`, `Commit`, `Withdraw`, `Promote`, `Fence`, `AssessHosts` |
| VolumePlugin | the computelet calls the storage provider's part on its host, for a disk. Each request names the host | `Stage`, `Promote`, `Unstage` |
| VolumeRuntime | the [volume provider library](https://github.com/ectobase/ectobase/blob/main/pkg/volumeprovider/doc.go) calls the authority of the storage: for the data itself, and for who may use it | `CreateVolume`, `ExpandVolume`, `DeleteVolume`, `Delegate`, `Publish`, `AuthorizeHost`, `Unpublish`, `Promote`, `Fence`, `Unfence`, `AssessHosts` |
| KeyManagement | a draft for encrypted volumes. Nothing in ectobase calls it, and no provider implements it | `WrapKey`, `UnwrapKey`, `Promote`, `ReleaseKey`, `Fence`, `Unfence` |

**How the computelet finds plugins.** It looks through one directory (`--plugin-dir`) at every heartbeat. A
socket says by its Identity which network or volume plugin it is and what it supports. A volume goes to the
one plugin that lists the driver of its connection. If two list it, neither gets it. The journal records
which plugin staged a volume, and only that one is asked to promote or unstage it: another one with the same
driver inherits nothing.

**Which devices ERI can describe.** For interfaces TAP, vhost-user, VF, vDPA and macvtap. For disks block
devices, vhost-user block sockets, native connections to a storage, and empty disks. The
[Cloud Hypervisor provider](https://cloud-hypervisor.ectobase.dev/) supports
some of them. With [Ceph](https://ceph.ectobase.dev/) it gets block devices
of the kernel's RBD client. A network that no host can serve is ruled out before the VM is placed. Whatever
else does not fit together, the provider answers with `UNSUPPORTED`.

## Which names a provider gets

Repeated calls carry the same names, so a provider can tell a repetition from something new. It must refuse a
known name with other content, and remember holders that have ended, also across a restart.

| Name | Stands for | Ends when |
|---|---|---|
| UID of the VolumePool or NetworkPlugin | one installation of a provider (`spec.storageProviderRef`, `spec.pluginRef`, `spec.providerRef` of a report) | the object is deleted. Registered again under the name, it is another provider |
| instance ID of a process (`instance_id` in the answers of `GetInfo` and `Probe`) | one run of an endpoint | the process exits |
| Host UID (`hostRef.uid`, `HostIncarnation.uid`) | one registration of a host | the `Host` is deleted. The next one under its name and address is another host |
| Machine UID (`machine_id`) | a VM, through all its runs | the Machine is deleted |
| `id` of a machine | one run of a VM: the UID of its execution | the run is over |
| attachment ID (`attachment_id`) | one use of a volume or interface. The range that central lends has the UID of central's grant, and each run in the cell that UID with its epoch: `<UID>.<epoch>` | the grant is released |
| binding revision (`status.hostBinding.revision`, `authorization.bindingRevision`, `binding_revision`) | the binding of an attachment to one host | another binding takes a higher one. None is used twice |

Two more rules:

- **What is counted by which epoch.** An interface is known by the Machine's UID and the interface's name, at an
  epoch of its own: that of the Machine, or a higher one if it was added later. A volume is known by its own UID, at an
  [epoch of its own](https://github.com/ectobase/ectobase/blob/main/internal/controllers/instance/allocate.go), as
  it can outlive a Machine. Never compare the epochs of two Machines to order access to a disk.
  `Unfence` must never bring an ended holder back.
- **A restarted provider process changes nothing.** No attachment, binding or authorization depends on the
  instance ID. It only tells a caller to read `GetInfo` again, and an operator that a process restarted.

## Can, ready, may

These are three questions, and each has an answer of its own:

| Question | Where the answer is |
|---|---|
| What **can** this provider do? | its capabilities: Identity, `status.capabilities`, the drivers of a plugin. A lost backend takes none of them away |
| Is it **ready** now? | `Probe`, `AssessHosts`, a condition `Ready` |
| **May** this host do this one thing? | `AuthorizeHost`, the condition `Authorized`, a refusal |

A provider that is not ready may refuse a call for that reason. But a refusal makes it neither unready nor
less capable. To be placed, a VM needs every provider that it uses to be ready for the host, the machine
runtime included. A VM that runs is left alone when one is not
([Provider readiness and placement](../operate/providers.md#provider-readiness-and-placement)).

## How a host gets access to a volume

1. `Publish` prepares the volume for an epoch. It returns no credential, and core refuses an answer that has
   one.
2. The cell binds the execution to a host, and writes that host to the grant as `status.hostBinding`, with a
   revision that grows with every other binding.
3. The volume provider calls `AuthorizeHost` for exactly this binding, and stores the answer in
   `status.authorization`. The API server refuses the write if the grant shows another binding by then, so a
   late answer replaces nothing newer.
4. The computelet reads the credential there and stages the volume.

This is what `AuthorizeHost` answers, by what the provider has on record:

| The request has | Answer |
|---|---|
| the same revision, host and intent | the same credential |
| an older revision | `STALE_BINDING_REVISION` |
| the same revision, but another host or intent | `BINDING_REVISION_CONFLICT` |
| a newer revision, and the old credential is revoked and its sessions are cut off | a new credential |
| a newer revision, before that | `PREVIOUS_BINDING_NOT_REVOKED`, and the caller tries again |

A provider also refuses

- a host that is cut off as a whole: `HOST_NOT_AUTHORIZED`
- an earlier registration of the host: `STALE_HOST_INCARNATION`
- while it is not ready itself: `PROVIDER_NOT_READY`
- while something is wrong with the data's integrity: `INTEGRITY_INCIDENT`. It may refuse `Publish` for that
  too. A grant that was not Ready before then shows `Ready=False/IntegrityIncident`, no host is chosen, and
  the Machine says `HostScheduled=False/IntegrityIncident`

A refusal removes `status.authorization`. It shows in the grant's condition `Authorized`, in the Machine's
`VolumesAuthorized` and in the message of its `InstanceReady`. The grant stays Ready. Core repeats the call
until the cause is gone, except after a stale revision, a revision conflict or an earlier registration, which
only another binding changes. A call without an answer changes nothing.

For whoever writes a storage provider:

- The request has the Machine's epoch and the volume's epoch in fields of their own. Compare each only with its
  own kind.
- An address is not a host. If your backend limits a credential to an address (Ceph: a `/32` or `/128`), it
  cannot tell two registrations of a host at that address apart. So make each credential for one attachment and
  one binding, and revoke and cut off the one before first.
- A credential that may have been used needs a cut at the backend before the volume goes to somebody else. A
  refusal alone never interrupts a VM.

!!! warning "Credentials are in the cell's API"

    The credential of a volume is in `status.authorization` of the execution's grant in the cell, never in
    central. The cell's controllers, the provider of the pool and the host of the execution can read it. Treat
    whoever reads VolumeAttachments there, and every backup of a cell's etcd, as you treat secrets.

## How networks stay independent

Networks differ more than disks: an EVPN network, a routed prefix and a port of a VPC have different fields,
lifetimes and rules. So core has no network object of its own. A Machine's interface names two things:

| Field of `attachment` | Meaning |
|---|---|
| `className` | the `NetworkAttachmentClass`, and by that the provider |
| `ref` | an object of the provider in the Machine's namespace, by group, kind and name |

The provider says which kinds it takes. What can be set for a network, or for one interface, belongs in the provider's
own objects, as typed fields that its API checks. Core has no field that it only hands on. The provider's API also
holds what should live long: networks, addresses, policy and routes. For evpn that is
[`Network` of `evpn.ectobase.dev/v1alpha1`](https://github.com/ectobase/ectobase-provider-evpn#readme), with an
IPv4 CIDR and an optional MTU. A Machine keeps its IP and MAC address there when it moves. A class can also offer
interfaces without any object. A provider must look `ref` up in the namespace of the grant, remember the UID that
it found, and refuse another object that takes over the name.

**Classes and plugins.** An operator registers each network provider as a `NetworkPlugin`, and offers it with a
`NetworkAttachmentClass`. That names the plugin, selects among the attributes that the hosts' plugins report, and
says which device kinds and whether live moves are allowed. Users name only the class.

- A grant keeps the plugin, by name and UID, and the class as it was. A change of the class affects new grants
  only.
- A Machine goes only to a cell and a host whose ready plugins serve **all** its interfaces.
- There is no default. An unknown class, or a plugin without a running provider, shows on the Machine.
- A `NetworkPlugin` that is registered again under its name is another provider, and gets no call for the grants
  of the one before.

**What a plugin hands to its backend.** `Attach` returns the device for the guest, optionally a MAC address and an
MTU, and a binding of at most 4096 bytes. Only the provider's own backend reads the binding. The computelet writes
it to `status.binding`, and core passes it to `NetworkRuntime.Commit` together with the host on record. Core only
compares bindings byte by byte. So for one attachment on one host a plugin must return the same bytes every time,
also after a restart. Whether a binding belongs to its host is for the provider to check.

**Every network provider can cut off a lost host.** Its backend has to declare
`eri.ectobase.dev/subject-fencing`. Without that its NetworkPlugin is not Ready, and nothing runs on its networks
([Host fencing at the network](../operate/providers.md#host-fencing-at-the-network)).
