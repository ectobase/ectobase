---
title: "The life of a Machine"
description: "From the first Machine to a running VM: assignment, delivery, boot, changes and loss"
---

# The life of a Machine

This page follows a Machine through the objects and controllers of central, its cell and its host: how it
starts, what passes between central and the cell, and what each later change sets off. You need it to read
the objects while something is going on, or before you change the code.
[How ectobase works](index.md#the-course-of-one-vm) has the short version.

## Which objects there are

All API groups are at `v1alpha1`.

| API group | Objects, and who writes them |
|---|---|
| [compute.ectobase.dev](https://github.com/ectobase/ectobase/blob/main/api/compute/v1alpha1), in central | **`Machine`**: yours. It names a class, volumes and interfaces, and can restrict the cells (`cellSelector`). With `evictionStrategy: External` no drain moves it.<br>**`MachineClass`**: size, and how its VMs may move.<br>**`ComputeCell`**: an operator registers it, with its lifecycle, revocation and labels. The cell's agent writes its registration, health, hosts, room and network profiles, and renews its heartbeat Lease. Central writes `Lost`, other conditions and `status.providers` |
| [storage.ectobase.dev](https://github.com/ectobase/ectobase/blob/main/api/storage/v1alpha1), in central | **`Volume`**: yours, of a **`VolumeClass`**. The volume scheduler places it in a **`VolumePool`**. The provider reports the pool's reach and capacity, and the Volume's progress and handle. The instance controller writes which Machine has it (`status.holder`), one at a time, and counts its epochs. The lifecycle controller says if its last writes may be missing (`LastWritesMissing`) |
| [networking.ectobase.dev](https://github.com/ectobase/ectobase/blob/main/api/networking/v1alpha1), in central | **`NetworkPlugin`**: an operator registers a network provider with it. The provider writes its capabilities and `Ready`.<br>**`NetworkAttachmentClass`**: offers the plugin to Machines ([how networks stay independent](computelet.md#how-networks-stay-independent)) |
| [runtime.ectobase.dev](https://github.com/ectobase/ectobase/blob/main/api/runtime/v1alpha1), in central | **`MachineInstance`**, **`VolumeAttachment`**, **`NetworkAttachment`**: the instance controller makes them for a Machine at its epoch. The central scheduler sets the cell, and the grants follow. Providers write the status of the grants.<br>**`Fence`**: the lifecycle controller's order to cut off |
| the same group, in a cell | The cell agent delivers copies of the cell's assignments and their grants, and of places that are held for a move. The cell makes everything that runs itself: executions, their grants and Fences. Here are also **`Host`**, **`HostAllocation`**, **`CellIdentity`** and **`CellConfiguration`**, which central does not have. A cell has no Machine |
| the groups of the providers | their own objects, such as evpn's `Network`. Only the provider reads them |

## Which record says what

No record implies another. That a Machine has a cell does not say that it runs, for example.

| What | Record | Who writes it |
|---|---|---|
| what the VM should be | `Machine.spec` | you |
| epoch of the assignment | `Machine.status.epoch` | central: the instance controller the first one, then the lifecycle controller |
| cell | `MachineInstance.spec.cellRef`, name and UID | the central scheduler, once |
| role | `MachineInstance.spec.role`. In central `Assignment`, or `Reservation` for a place in the cell to which a Machine moves. In the cell `Execution` or `MigrationTarget` | central's instance controller, or the cell controller manager |
| host | `spec.hostRef` of the execution, in the cell only | the cell scheduler |
| host of a grant | `status.hostBinding` of the execution's grants, with a revision | the cell controller manager |
| right of the host to the volume | `VolumeAttachment.status.authorization`, for one revision | the volume provider |
| room on the host | `HostAllocation` | the cell scheduler and the host's reports, as far as the cell-apiserver lets them |
| access to disk and network | the grants, the provider's own records, and Fences | the providers |

**The assignment to a cell is final.** Central alone makes it, and nobody changes it, central included. A move to
another cell is a new instance at a later epoch, and its grants go to the same cell. A cell that was created
again under its name is another cell and inherits nothing. There is no separate object for an assignment.

Central enforces that in three places:

- **Validation:** a `cellRef` is set once. A grant always belongs to the same instance.
- **Admission:** a grant is assigned only to the cell of its instance. A cell creates nothing in central and
  writes only the fields that it reports.
- **Storage:** a cell reaches an instance or grant only while its `spec.cellRef` names that cell by name and UID.

## How a Machine starts

This Machine has a boot disk and an interface of an evpn network. Both exist already.

```yaml
apiVersion: compute.ectobase.dev/v1alpha1
kind: Machine
metadata: {namespace: tenant, name: web}
spec:
  machineClassRef: {name: small}
  power: "On"
  interfaces:
    - name: eth0
      attachment:
        className: evpn
        ref: {apiGroup: evpn.ectobase.dev, kind: Network, name: blue}
  volumes:
    - name: root
      volumeRef: {name: web-root}
```

A Machine has at least one Volume and boots from the first one, which cannot be replaced or moved to another
position.

`volumeRef` is only a name. If it has to be one exact Volume, add its `metadata.uid` as `volumeUID`:

```yaml
  volumes:
    - name: root
      volumeRef: {name: web-root}
      volumeUID: 6c1f0f6e-2f7b-4f0a-9d3e-8a4f5b6c7d8e   # optional
```

Central then treats a Volume of that name with another UID as one that is not there, each time it looks the name up:
before the first start, for a disk that is added, and before a move or a recovery through central. A move or a
recovery inside the cell goes on with the same volume and looks nothing up. For a program that creates a Volume and
then a Machine this closes the gap between the two
([what the Machine says](../operate/volumes.md#another-volume-under-the-name)).

```mermaid
sequenceDiagram
  participant R as Central's controllers
  participant P as Providers
  participant B as Cell agent
  participant L as Cell's controllers
  participant H as Computelet
  R->>P: Assignment, with a grant for each volume and interface
  P-->>R: Constrained: the cells that can have them
  R->>P: The cell, on the assignment and its grants
  P->>P: Lend the range of epochs to that cell
  P-->>B: Grants are Ready
  B->>L: Copies of the assignment and its grants
  L->>P: Execution at the first epoch, with grants of its own
  P-->>L: Grants are Ready
  L->>H: Bind the execution to the host
  L->>P: The host, on each grant
  P-->>H: Authorization, with the volume's credential
  H->>H: Attach interface, stage volume, create the VM
  H-->>P: Binding of the interface
  P->>P: Commit: announce the address on that host
  H-->>L: State
  L-->>B: Current execution, on the assignment
  B-->>R: The same in central
```

*Arrows are writes to an API that the other side reads. Every step can be repeated by itself.*

1. **The disk has to exist.** A `Volume` goes from `Pending` over `Provisioning` to `Available` or `Failed`. Its
   provider can fill it from an [OCI disk artifact](../providers/disk-artifact.md). A disk on the host is a Volume
   too, of the class `local-ephemeral`.
2. **Central makes the assignment and its grants.** Each provider looks at its grant and writes in which cells it
   can serve it: `Pending` becomes `Constrained`.
3. **Central picks the cell** once every grant is at least `Constrained`. All grants, the Machine's `cellSelector`
   and the room for the class have to agree on one cell ([how it chooses](placement.md#how-central-picks-a-cell)).
4. **The providers lend** each volume and interface to that cell for the range of epochs, and set the grants
   `Ready`.
5. **The cell agent copies** the assignment and its grants to the cell, once all of them are Ready, on that cell and
   not being deleted. Before it copies a grant or lets the assignment start, the agent checks that
   `spec.instanceName` and `spec.instanceUID` on the grant identify the assignment in central. A disk can
   have a different epoch. The copies have UIDs of their own, and carry the central one in a label.
6. **The cell makes the execution** at the first epoch of the range, with grants of its own. The providers prepare
   these in the cell. The storage publishes the volume, without a credential.
7. **The cell scheduler reserves room and binds** the execution to a host. It stays there, unless the host refuses.
8. **The volume provider authorizes the host**, and the computelet starts the VM
   ([what has to be true before](computelet.md#what-must-be-true-before-something-starts)).
9. **The network provider announces the interface** once the grant shows the plugin's binding and the host.

### When is it up?

Three things can be true at different times:

| You see | It means |
|---|---|
| the grants are `Ready` | the cell may start the VM |
| the Machine is `Running` | the hypervisor started the VM |
| `committedEpoch` and `committedBinding` on the execution's grant fit its binding | the network accepted the interface |

So a VM can run without a network for a while. Core repeats the same binding until the provider takes it. The
Machine's `NetworkReady` is there only if something is wrong (`ClassNotFound`, `NoProvider`,
`ProviderUnavailable`, `BindingConflict`) or if the network waits for something, such as another Machine that still has
the interface (`AttachmentNotPrepared`). Nothing tells you yet that packets really arrive.

Machines and instances are `Pending`, `Running`, `Stopped`, `Paused` or `Terminated`. The wanted power is `On` or
`Off`. [Paused](../operate/machines.md#a-machine-that-is-paused) is a guest that stands still since a live move
failed. `Terminated` is a VM that ended by itself, and leads to its recovery.

If the guest pauses while a host drain looks for a place for it, the cell gives up the reservation
and reports `LocalRecovery=False/AwaitingOperator` on the assignment. The drain can try again when
the guest runs. A migration or release already on record follows its own rules.

## What crosses between central and a cell

The cell agent is the only path between the two. It fetches and reports, and central never calls a cell. It uses the
cell's certificate for central (`ectobase:cell:<cell>:<UID>:<number>`), which it renews itself. Whatever a cell agent
sends, central's API server lets a cell read and write only what is in this table.

| Object | From central to the cell | From the cell to central |
|---|---|---|
| Machine | nothing. The instance carries its identity (`spec.machineRef` and a label) | nothing |
| MachineInstance, an assignment | its spec and the phase of its delegation, with its central UID as a label. The cell only reads it | the epoch and host that run, the state, `status.responsible`, the optional report of [guest driver activation](../operate/machines.md#a-disk-or-interface-that-the-guest-does-not-see) (`status.guestActivationPending`), its part in a live move to another cell, which volumes may miss their last writes, that it gave the Machine back, facts about the host (capabilities, migration group, drain, storage addresses), and the conditions `Delivered`, `HostScheduled`, `Ready`, `LocalEpochsAvailable`, `LocalRecovery`, `StopOverdue`, `VolumesAuthorized`, `EvictionRequested` and `MigrationRequested` |
| MachineInstance, a place for a move | its spec, without `hostRef` | the host that holds the place, facts about it, and the conditions `Delivered`, `HostScheduled`, `Ready` and `RecoveryRequested`, which says that this host is lost |
| VolumeAttachment | its spec, phase and connection, which has no credential | the cell agent's finalizer, which holds the grant while the cell has a copy. Which host has the volume, the credential, and what hosts said when they let go stay in the cell. A failure shows in the `Ready` of the instance |
| NetworkAttachment | its spec without `backendRef`, its phase and context | the cell agent's finalizer |
| ComputeCell | its own one only: UID and registration. The cell learns of its lifecycle, revocation and loss by refusals and by marks on its heartbeat Lease | the registration, once. Health, with counts of hosts. The hosts' identities and addresses. Room for each class, network profiles, the providers that serve the cell, and conditions of its own |
| MachineClass | it can read them | nothing |
| Host, HostAllocation, the hosts' journals | central has none | only sums. A quarantined host counts as such, and not as room |
| HostProviderStatus | what central has for the cell's hosts, to read | nothing. Providers report to central themselves, and what the machine runtimes say stays in the cell |
| the heartbeat Lease `ectobase-cells/cell-<cell>` | the mark of a loss | renewals: holder, time and duration |

The cell agent compares each grant with its copy. A change to one disk leaves the other grants alone.
If only a grant's status changes, the agent writes just the status, with the UID of that copy. Before it
sets the assignment to `Active`, it reads the copies directly from the cell to check that each grant and its
status arrived. While the cell waits, the assignment in central says `Delivered=False` with the reason
`WaitingForGrants` and names the grant. This also applies when a running Machine asks for another disk
and the grant in central belongs to an earlier assignment.
The [checks for releasing a grant](cell.md#what-central-sees-of-it)
still apply when a disk leaves.

Two of these reports have an order. The cell agent says that a VM runs on another host only once the list of hosts in the
`ComputeCell` is as new as that host is, and writes the list first if it is not. Central decides by the list whether the
host of a VM is lost, so it does not take one that has just come back for lost.

What the cell agent cannot write, it tries again after a minute at the latest. So central is up to date within about a minute
of an outage, also if no watch brings an event.

The code is in [`internal/cellagent`](https://github.com/ectobase/ectobase/tree/main/internal/cellagent): `replicate.go`
for the way down, and `reflect.go`, `health.go` and `capacity.go` for the way up.

## What each later change does

| What happens | What follows |
|---|---|
| **Power off** | The host stops the guest. This waits for no grant |
| **A volume is removed** | If the VM runs, its host unplugs the disk first, then the grant is released. A guest that does not let go of the disk holds up only that: the instance stays Ready, with the reason `VolumeDetachFailed`. If it is off, the disk is released at once. The boot disk stays |
| **A volume is added** | It is staged at once, and plugged into a VM that runs. Until the VM has it, the instance is `Ready=True` with the reason `VolumeNotPlugged`. The message says what the volume waits for, and nothing else of the VM waits for it. `status.volumes` of the Machine says the same for each disk. If the machine runtime cannot plug it, it arrives with the next power cycle |
| **An interface is added** | It gets epochs of its own, above all that the VM used so far, and a slot on the host. The host puts it on the network, and plugs it into a VM that runs. Until the VM has it, the instance says `InterfacesPlugged=False` with the reason `InterfaceNotPlugged`. The message says what the interface waits for, and nothing else of the VM waits for it. If the machine runtime cannot plug it, it arrives with the next power cycle |
| **An interface is removed** | If the VM runs, its host unplugs the card first, then takes the interface off the network, and then the grant is released. If the guest keeps the card for 10 seconds, the interface goes off the network all the same, and the guest sees a card without a connection. Only if the call that plugs the card is still without an answer, the interface stays on the network until the runtime has confirmed that the card is out. The host asks for the card again until it is out, at the latest when the VM is off. Meanwhile the VM does not move live, and the instance says `InterfacesPlugged=False` with the reason `InterfaceStillPlugged`. The interface can be added again under the same name: it is a new one then, with epochs of its own |
| **An interface names another network** (`attachment.ref`) | The VM keeps the network that it has: in its cell, whatever happens to its host, and in a live move to another cell. The Machine says `NetworkChangePending=True` and names both networks. The new one comes with the next offline move, or when central recovers the VM. If the VM never ran, as with a network that does not exist, it starts anew with the new one by itself |
| **The Machine is deleted** | The host ends the VM and lets go of disks and interfaces, and the backends withdraw them. The Machine stays until all of that is done. If the host cannot be reached, it is cut off first. Volumes and networks that you made stay |
| **The VM ends by itself**, or its host reports another network binding than before (`BindingChanged`) | The cell releases the epoch and starts the next one ([how a run ends](cell.md#how-one-run-ends-and-the-next-begins)) |
| **The host is lost** | The cell has it cut off with a Fence, and starts the VM elsewhere ([what happens when a host is lost](failure.md#what-happens-when-a-host-is-lost)) |
| **The cell is lost, or an operator orders a recovery** | Central ends the whole range with a Fence, and gives the Machine a new cell or the same one with a new range |
| **The host is drained, or you ask for a new place** | The VM [moves](migration.md) |

A **Fence** names the providers that have to cut something off, and what. Each answers `Enforced` or `Failed`, and the
Fence is `Complete` once all did it. Only then the next epoch starts. The Fence stays on record until nothing of it
stands at a backend any more. `HostHealthy` says whether the host let go, and `Lifted` what is left
([A Fence that stays](../operate/fences.md#a-fence-that-stays)).

In the code, the first epoch is set by the
[instance controller](https://github.com/ectobase/ectobase/tree/main/internal/controllers/instance), each later range
by the [lifecycle controller](https://github.com/ectobase/ectobase/blob/main/internal/controllers/lifecycle/doc.go) of
central, and each epoch within a range by that of the
[cell](https://github.com/ectobase/ectobase/tree/main/internal/celllifecycle).
