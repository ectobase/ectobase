---
title: "Who cleans up what"
description: "What ectobase removes by itself, and what stays until somebody removes it"
---

# Who cleans up what

Running a VM leaves state in central, in a cell, on a host and at the storage and network backends. This page
says for each kind who removes it and when, and what to do if it stays. **Nearly all of it goes by itself.** The
few things that do not are [in one table](#what-stays-until-somebody-removes-it), and none of them stops a VM or
lets a second one write.

| What you see, or want | Read |
|---|---|
| a machine is gone for good, or another one takes over its name | [After a host is gone for good](#after-a-host-is-gone-for-good) |
| a new machine has `InventoryComplete=False/JournalMissing` and gets no VM | [After a host is gone for good](#after-a-host-is-gone-for-good), step 3 |
| an object in central that does not go | [In central](#in-central) |
| an object in a cell that does not go | [In a cell](#in-a-cell) |
| something on a host's disk or in its runtime | [On a host](#on-a-host) |
| a namespace that stays `Terminating` | a Fence or a grant in it still waits: [In central](#in-central) |
| you want to know what never goes by itself | [What stays until somebody removes it](#what-stays-until-somebody-removes-it) |

An *epoch* is one run of a Machine. Each has a MachineInstance and *grants* of its own: one VolumeAttachment for
each volume, one NetworkAttachment for each interface. A *copy* is the object that a cell has of one of central's.

## The rules

1. **A normal end cuts nobody off.** After a stop, a move or a deletion, the host says that it let go. No
    [Fence](fences.md) is made, and no backend blocks anything.

2. **ectobase says when, the provider does it.** What an epoch, a Machine or a Volume leaves on a backend or a
    host is the provider's to remove.

3. **Whoever is away holds up what needs its word.** Its state stays until it is back, or until a Fence cuts it
    off. Meanwhile the storage lets no second host write.

4. **Time alone never lets a second writer in.** Where ectobase stops waiting for a host, it has the host cut off
    first. A wait for a provider or an operator has no limit.

## In central

| State | It goes when | If it stays |
|---|---|---|
| **MachineInstance** of an epoch | the epoch has ended and its grants are gone. After a move or a recovery, the next epoch's must exist too | look at its grants |
| **Grant** (VolumeAttachment, NetworkAttachment) | its epoch has ended, and the host, the cell's agent and the provider let go of it, in that order | see [below](#a-grant-that-stays) |
| **Fence** | nothing of it stands at a backend, and no grant that it covers is left | [A Fence that stays](fences.md#a-fence-that-stays) |
| **Assignment** of a Machine to a cell | the cell reported that nothing of the Machine is left there. After a live move: once the Machine runs in the other cell | [A Machine that waits in its cell](machines.md#a-delegated-machine-that-waits-in-its-cell). If the cell is lost, [confirm its exclusion](lost-cell.md#the-cell-failed-confirm-its-exclusion-recover-then-readmit) |
| **Volume** | the user deletes it and no Machine has it any more. The provider deletes the data first. A Volume outlives its Machines | [A Volume that cannot be deleted](volumes.md#a-volume-that-cannot-be-deleted) |
| **Holder of a Volume** (`status.holder`) | the Machine is gone, is being deleted, or does not name the Volume any more (or expects another one of that name), and no grant of it is left | [A volume that another Machine has](volumes.md#a-volume-that-another-machine-has) |
| **`LastWritesMissing`** on a Volume | somebody acknowledges the epoch that it names, or the Volume goes | [A host that is not sure of the last writes](machines.md#a-host-that-is-not-sure-of-the-last-writes) |
| **Provider's report on a host** (HostProviderStatus) | the cell no longer lists the host or the provider | it goes when central or the cell agent is back |
| **A cell's Lease, accounts and roles** | the [ComputeCell is deleted](central.md#cells), which waits until the cell is `Retired` and empty | the ComputeCell's `Retired` condition says what is left |

Some details:

- **An instance that only holds a place for a move** has no grants. It goes as soon as that move is given up, or
  once the first run in the new cell has taken the room over.
- **A Fence of a storage that blocks by address** stays while the cell or the host is away, also after its
  Machine was deleted. The block is taken back once the cell said that the host has nothing left of the old run.
  Its namespace cannot be deleted until then. Ceph's block ends by itself after some hours, and if the Machine is
  deleted, the Fence does not wait for that. The Fence by which central decided who has a Machine in a live move
  goes in the same way.

### A grant that stays

- **It waits for the host.** The Machine says which one. If the host is `Lost`, or is
  [not sure of the last writes](machines.md#a-host-that-is-not-sure-of-the-last-writes), or stays silent, a Fence
  replaces its word by itself. See
  [A Machine that waits for its last host](machines.md#a-machine-that-waits-for-its-last-host-to-let-go) and, for
  a volume, [A volume that its last host did not let go
  of](volumes.md#a-volume-that-its-last-host-did-not-let-go-of).
- **It waits for the provider.** Nothing replaces a provider's word. Bring it back. If it is gone for good, see
  [Change or remove a provider](change-providers.md).
- **It was prepared for a live move to another cell.** It goes once that move is given up. If that cell is `Lost`,
  central lets go in the cell agent's place, without an operator, as nothing there could write yet. There is one
  exception: the Machine's own cell is lost as well, and the Machine was recovered before the backends released
  these grants. Its next start then waits until an operator confirms the other cell's exclusion too.
  `Recovery=False/AwaitingExclusion` names that cell.

### A holder that ectobase does not know

A volume or network backend can have a holder on record whose grant no longer exists, for example after central's
database was restored. ectobase cannot ask a backend for its holders, so **it stays until an operator removes
it**. You see it when the next holder is refused (`ReleaseRequired`), or when the Volume cannot be deleted
(`InUse`).

- If a Machine waits for the volume, [order that Machine's
  recovery](machines.md#order-the-recovery-of-an-epoch).
- Otherwise free it at the backend.
- An address that is still announced shows nowhere in ectobase.
  [Restoring central's database](restore.md#restoring-centrals-database) says what a restore leaves.

## In a cell

A cell has no garbage collector: a deletion there removes the object alone, and nothing that belongs to it.

| State | It goes when | If it stays |
|---|---|---|
| **Copies of assignments and grants**, made by the cell agent | central's object is gone or being deleted, and the host has let go. Without central they stay, and the VMs run on | bring central or the cell agent back |
| **Executions, grants and Fences**, made by the cell for the runs of a Machine | the run is over. The cell needs no central for it, but the provider and the host | [A Machine that waits in its cell](machines.md#a-delegated-machine-that-waits-in-its-cell), [A deleted host that never let go](fences.md#a-deleted-host-that-never-let-go-of-an-interface) |
| **Allocation record of a host** (HostAllocation) | its Host was deleted and it is empty. Entries go with their instances | [Repair a host's records](repair-host.md) |
| **Host** | a cell admin deletes it. **It stays until then**, also if the machine is gone for good | [Removing a host](remove-host.md#removing-a-host) |
| **Lease of a host** | **a cell admin deletes it**, also after the Host was deleted | [After a host is gone for good](#after-a-host-is-gone-for-good) |
| **The machine runtime's report on a host** (HostProviderStatus of the kind `MachineRuntime`) | **a cell admin deletes it.** Each new registration of a host makes another | the same |
| **Mark that a host was lost**, on its Lease | the host has returned. The mark of a deleted Host has no effect | – |
| **Reports of volume and network providers**, copied by the cell agent | central's are gone. Without central they stay, and say that they are out of date | – |
| **Retired certificate of a host or a provider** (RevokedHostCredential) | **a cell admin deletes it.** The cell refuses that until the certificate has expired | [Retiring a host's credential](hosts.md#host-incarnations-and-retiring-a-hosts-credential), [a provider's](certificates.md#taking-back-a-providers-certificate) |

When the cell removes what it made for a run:

- **A run that only holds a place for a drain** goes as soon as that move is given up, also while its host is
  `Lost`: that host has nothing of it.
- **A run that finds no room in the cell** goes at once, and its grants after it, as no host has them.
- **After a live move** the run that the guest left goes once its host let go. If the move is given up, its target
  and the target's grants go in the same way. The backends release them before that if the target's host is `Lost`,
  as the target never could write.
- **After the cell cut a run off**, because the host is `Lost` or is not sure of the last writes, the backends
  release the grants without the host's word. The Machine can then go to another cell, and only the host's own hold
  stays until it is back.
- **A Fence** goes once nothing of it stands at a backend, the grants it covers are gone, and the next run exists
  or the cell no longer has the Machine.

### After a host is gone for good

Do this for a machine that never comes back, also if another one is to take over its name. Do the steps in this
order, as a cell admin, and before the new machine starts.

1. **Retire its certificate**, and wait for the script's `complete`
    ([what it does](hosts.md#host-incarnations-and-retiring-a-hosts-credential)):

    ```sh
    hack/cell-retire-credential.sh <old-cert.pem> "<reason>"
    ```

    If no machine takes over the name, take the host out of `cell.hosts`, upgrade, and delete its Secrets
    `ectobase-hypervisor-<host>`, `ectobase-volumeplugin-<host>` and `ectobase-migration-<host>`, which
    cert-manager leaves.

2. **Delete the Host**, and wait until its allocation record is gone. Nothing is bound to the old registration
    then:

    ```sh
    kubectl delete host <host>
    kubectl wait hostallocation/<host> --for=delete --timeout=10m
    ```

    If the cell refuses the deletion, it says what it waits for: [The deletion is
    refused](remove-host.md#the-deletion-is-refused). If the record stays, an interface is not cut off yet:
    [A deleted host that never let go](fences.md#a-deleted-host-that-never-let-go-of-an-interface).

3. **Delete its Lease:**

    ```sh
    kubectl -n ectobase-system delete lease <host>
    ```

    The Lease names the [operation journal](repair-host.md#the-operation-journal-is-not-verified) of the old
    machine. A new machine that finds it reports `InventoryComplete=False/JournalMissing` and gets no VM. If that
    has happened, stop the new machine's computelet, delete the Lease, and start the computelet again: while it
    runs, it writes the old name back.

    !!! danger "Only for a machine that is gone"

        Never delete the Lease of a machine that is still in use. A journal that it lost would then go
        unnoticed, and with it a VM or a disk that nobody knows of.

4. **Delete the runtime's reports** of Hosts that no longer exist. The `HOST-UID` of such a report is the UID of no
    Host. Only delete those of the kind `MachineRuntime`: the cell agent removes the others itself.

    ```sh
    kubectl get hosts -o custom-columns=NAME:.metadata.name,UID:.metadata.uid
    kubectl get hostproviderstatuses -o custom-columns=NAME:.metadata.name,KIND:.spec.providerRef.kind,HOST:.spec.hostRef.name,HOST-UID:.spec.hostRef.uid
    kubectl delete hostproviderstatus <name>
    ```

Now a new machine can register under the old name, with a certificate of its own.

If you skip steps 3 and 4, a report that stays harms nothing, as nobody reads it once the Host is gone. A Lease
that stays harms only a new machine of that name.

If the old machine comes back after all, boot it before it joins again: the cell knows nothing of its old VMs any
more, so they run on there, cut off.

## On a host

| State | It goes when | If it stays |
|---|---|---|
| **VM, disks and network devices**, made by the runtime and the plugins | an epoch ends and the computelet orders it. It repeats the order until the plugin answers OK. After a reboot of the host they are gone, and the volume and network plugins start empty | look at the plugin's log and [its guide](../providers/cleanup.md#each-provider) |
| **Machine that nobody in the cell explains** (`foreignMachines`) | **an operator removes it** through the runtime. The host takes no new work meanwhile | [Remove a foreign machine](repair-host.md#remove-a-foreign-machine) |
| **Operation journal of the computelet** | see below | see below |

**The operation journal** is in `/var/lib/ectobase/computelet/journal`. It has one entry for each call that changes
something. The computelet writes it anew when it starts and after every 1,024 entries, and leaves out what is no
longer needed:

- an answered call of which a newer entry says the same, so repeated calls do not add up;
- a finished call, seven days after it ended. A volume's `Stage` and `Unstage` stay as long as the host has a grant
  of that volume;
- the calls of a live migration, once the machine that they are about was deleted, and not before those seven days.

A call whose outcome is unknown has no time limit. It ends with the answer of the runtime or the plugin, or when an
operator [resolves it](repair-host.md#resolve-an-entry-by-hand). A `journal init` and each `journal resolve` leave a
line that **stays for good**. If the host loses power while the file is written, a file `.journal-*` can stay in the
directory. You can delete it while the computelet is stopped.

## What stays until somebody removes it

| What | Grows with | Who can remove it |
|---|---|---|
| Blocks by address of a cell that is gone for good | each Fence of that cell whose host did not come back | storage admin, [at the backend](fences.md#a-cell-that-is-gone-for-good) |
| Lease of a removed host | each host name ever used | cell admin, [as above](#after-a-host-is-gone-for-good) |
| Machine runtime's report of a removed host | each registration of a host | cell admin, as above |
| Retired certificates of hosts and providers | each retired certificate | cell admin, once it has expired |
| `journal init` and `journal resolve` lines | each use of the command | nobody; they are the record of who did what |
| A holder that ectobase does not know | rare: a restored database, a hold removed by hand | operator, [at the backend](#a-holder-that-ectobase-does-not-know) |
| Records of ended attachments at a provider | each attachment | depends on [the provider](../providers/cleanup.md#each-provider) |

None of them lets a second writer in, and none stops a running VM. ectobase's own objects of these kinds are small.
A record at a provider can become so long that it slows calls down, or that a Machine cannot recover any more: see
the providers' guides.
