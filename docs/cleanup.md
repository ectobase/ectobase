# Who cleans up what

Running a VM leaves state in central, in a cell, on a host and at the storage and
network backends. This page says for each kind of state who makes it, who removes
it and when, what happens if that one is away, and what an operator does if it
stays. It is for people who run ectobase and for people who write a provider.

State that nothing removes today is listed as **stays until …**, and once more
[in one table](#what-stays-until-somebody-removes-it).

An *epoch* is one run of a Machine. Each has its own MachineInstance and its own
*grants*: one VolumeAttachment for each volume, one NetworkAttachment for each
interface. A *copy* is the object that a cell has of one of central's.

## The rules

1. **A normal end cuts nobody off.** After a stop, a move or a deletion, the host
   says that it let go. No [Fence](architecture.md#7-failure-model-fencing-and-recovery)
   is made, and no backend blocks anything.
2. **Core says when, the provider does it.** Core orders each release, and says when
   an epoch, a Machine or a Volume is over. What that leaves on a backend or a host is
   the provider's to remove.
3. **Whoever is away holds up what needs its word.** Its state stays until it is back,
   or until a Fence cuts it off. Meanwhile the storage lets no second host write.
4. **Time alone never lets a second writer in.** Where core stops waiting for a host, it
   has the host cut off first. A wait for a provider or an operator has no limit.

## In central

| State | Removed when, and by whom | If that one is away | If it stays |
|---|---|---|---|
| **MachineInstance of an epoch**, made by central | by central, once the epoch has ended and its grants are gone. After a move or a recovery also only once the next epoch's exists. One that only holds a place for a move has no grants, and goes as soon as that move is given up, or, for a delegated Machine that goes to another cell, once its first run there has the room | central goes on when it is back | look at its grants, the next row |
| **Grant**, made by central | when its epoch ends. The host, the cell's broker and the provider each let go of it, in that order | it stays, and the Machine says which host it waits for. When the host is `Lost`, a Fence replaces its word, by itself. So it does when the host is [not sure of the last writes](operations.md#a-host-that-is-not-sure-of-the-last-writes). Nothing replaces a provider's word. The grants that a live move prepared for another cell go once that move is given up. If that cell is `Lost`, central lets go in the broker's place, without an operator, as nothing there could write yet. Only if the Machine's own cell is lost as well, and the Machine was recovered before the backends released them, does its next start wait until an operator confirms the other cell's exclusion, too. `Recovery=AwaitingExclusion` names that cell | a provider that is gone for good: [A network provider that was registered again](operations.md#a-network-provider-that-was-registered-again). Else [A Machine that waits for its last host](operations.md#a-machine-that-waits-for-its-last-host-to-let-go), [a volume that is not let go of](operations.md#a-volume-that-its-last-host-did-not-let-go-of) |
| **Fence**, made by central for an epoch that could not end by itself | **stays until its Machine is deleted.** Kubernetes then removes it, once no grant that it covers is left. Central removes one itself: that by which it decided who has a Machine in a live move, if it cut nobody off | – | nothing to do: it is one small object for each such epoch. Leave it there |
| **Assignment** of a delegated Machine, made by central | by central, once the cell has reported that nothing of the Machine is left there. After a live move, once the Machine runs in the other cell: that cell took over, so the old one's word is not needed | central waits for the cell. If the cell is lost, an operator [confirms that](operations.md#the-cell-failed-confirm-its-exclusion-recover-then-readmit) | [A delegated Machine that waits in its cell](operations.md#a-delegated-machine-that-waits-in-its-cell) |
| **Provider's report on a host** (HostProviderStatus), made by central | by central, once the cell no longer lists the host or the provider | goes when central or the broker is back | – |
| **A cell's Lease, accounts and roles**, made by central | by central, when the [ComputeCell is deleted](deployment.md#cells), which waits until the cell is `Retired` and empty | – | the ComputeCell's `Retired` condition says what is left |
| **Volume**, made by a user | when the user deletes it: once no Machine has it any more, the provider deletes the data, then the object goes. A Volume outlives its Machines | the Volume waits for the provider | `Ready=False/InUse`: the Machine in the message still has it, or the backend still has a holder, see below |
| **Holder of a Volume** (`status.holder`), set by central when a Machine takes the Volume | by central, once the Machine is gone, is being deleted or does not name the Volume any more, and no grant of it is left | – | the next Machine says `VolumeInUse` with the holder's name. What it waits for is the holder's grant, see above |

**A holder that core does not know.** A volume or network backend can have a holder on
record whose grant no longer exists, for example after central's database was restored.
Core cannot ask a backend for its holders, so **it stays until an operator removes it**.
It shows when the next holder is refused (`ReleaseRequired`), or when the Volume cannot
be deleted (`InUse`). For a volume that a Machine waits for, order that Machine's
recovery; otherwise free it at the backend. An address that is still
announced shows nowhere in core. What a restore leaves is in
[Restoring central's database](operations.md#restoring-centrals-database).

## In a cell

| State | Removed when, and by whom | If that one is away | If it stays |
|---|---|---|---|
| **Copies of instances and grants**, made by the cell's broker | by the broker, once central's object is gone or being deleted and the host has let go | without central they stay, and the VMs run on. Without the host they stay until it is back or fenced | [A deleted host that never let go](operations.md#a-deleted-host-that-never-let-go-of-an-interface) |
| **Executions, grants and Fences of a delegated Machine**, made by the cell | by the cell itself. An execution that only holds a place for a drain goes as soon as that move is given up, also while its host is `Lost`: that host has nothing of it. One that finds no room in the cell goes at once, and its grants after it, as no host has them. After a live move the execution that the guest left goes, once its host let go. If a live move is given up, its target and the target's grants go in the same way, once that host let go. The backends release them before that if the host is `Lost`, as the target never could write. Once the cell has cut off a `Lost` host, or an epoch whose host is not sure of the last writes, the backends release the grants without its word. The Machine can then go to another cell, and only the host's own hold on them stays until it is back. A Fence goes once the grants it covers are gone and the next execution exists, or the delegation has ended | the cell needs no central for it, but the provider and the host | [A delegated Machine that waits in its cell](operations.md#a-delegated-machine-that-waits-in-its-cell) |
| **Allocation record of a host** (HostAllocation), made by the scheduler | entries go with their instances. The record of a deleted Host goes once it is empty | the scheduler goes on when it is back | – |
| **Host**, registered by its computelet | when a cell admin deletes it. **It stays until then**, also if the machine is gone for good | – | delete it, once the machine will not come back under that name |
| **Lease of a host**, made by its computelet | **stays until a cell admin deletes it**, also after the Host was deleted | – | [After a host is gone for good](#after-a-host-is-gone-for-good) |
| **The machine runtime's report on a host** (HostProviderStatus), made by its computelet | **stays until a cell admin deletes it.** Each new registration of a host makes another | – | the same |
| **Mark that a host was lost**, on its Lease, set by the cell | by the cell, once the host has returned. The mark of a deleted Host has no effect | – | – |
| **Reports of volume and network providers**, copied by the broker | by the broker, once central's are gone | without central they stay, and say that they are out of date | – |
| **Retired certificate of a host or a provider** (RevokedHostCredential), made by a cell admin | **stays until a cell admin deletes it.** The cell refuses that until the certificate has expired | – | [Retiring a host's credential](deployment.md#host-incarnations-and-retiring-a-hosts-credential), [a provider's](deployment.md#taking-back-a-providers-certificate) |

A cell has no garbage collector: a deletion there removes the object alone, and
nothing that belongs to it.

### After a host is gone for good

For a machine that never comes back, also if another one is to take over its name. If
it does come back, booting it before it joins again is up to you: the cell knows nothing
of its old VMs any more, so they run on there, cut off
([Many hosts lost at once](operations.md#many-hosts-lost-at-once)).

Do the steps in this order, as a cell admin, and before the new machine starts:

1. [Retire its certificate](deployment.md#host-incarnations-and-retiring-a-hosts-credential),
   and wait for the script's `complete`. If no machine takes over the name, take the
   host out of `cell.hosts`, upgrade, and delete its Secrets
   `ectobase-hypervisor-<host>`, `ectobase-volumeplugin-<host>` and
   `ectobase-migration-<host>`, which cert-manager leaves. Then delete the `Host`:

   ```sh
   hack/cell-retire-credential.sh <old-cert.pem> "<reason>"
   kubectl delete host <host>
   ```

   You need not wait until the host is `Lost`. What it held is cut off as described in
   [A deleted host that never let go](operations.md#a-deleted-host-that-never-let-go-of-an-interface),
   and its VMs start on other hosts.
2. Wait until its allocation record is gone. Nothing is bound to the old registration then:

   ```sh
   kubectl wait hostallocation/<host> --for=delete --timeout=10m
   ```

   If it stays, the section named in step 1 says what it waits for.
3. Delete its Lease:

   ```sh
   kubectl -n ectobase-system delete lease <host>
   ```

   The Lease names the [journal](operations.md#uncertain-operations-and-foreign-machines)
   of the old machine. A new machine that finds it reports
   `InventoryComplete=False/JournalMissing` and gets no VM. If that has happened, stop the
   new machine's computelet, delete the Lease, and start the computelet again: while it
   runs, it writes the old name back.

   Never do this for a machine that is still in use: a journal it lost would then go
   unnoticed.
4. Delete the runtime's reports of Hosts that no longer exist. The `HOST-UID` of such a
   report is the UID of no Host:

   ```sh
   kubectl get hosts -o custom-columns=NAME:.metadata.name,UID:.metadata.uid
   kubectl get hostproviderstatuses -o custom-columns=NAME:.metadata.name,KIND:.spec.providerRef.kind,HOST:.spec.hostRef.name,HOST-UID:.spec.hostRef.uid
   kubectl delete hostproviderstatus <name>
   ```

   Only delete those of the kind `MachineRuntime`. The broker removes the others itself.

Now a new machine can register under the old name, with a certificate of its own. The
`RevokedHostCredential` stays, and the cell refuses to delete it before the old
certificate has expired.

A report that stays harms nothing: nobody reads it once the Host is gone. A Lease that
stays harms only a new machine of that name.

## On a host

| State | Removed when, and by whom | If that one is away | If it stays |
|---|---|---|---|
| **VM, disks and network devices**, made by the runtime and the plugins | when the computelet orders it, as an epoch ends. After a reboot of the host they are gone, and the volume and network plugins start empty | the computelet repeats the order until the plugin answers OK | look at the plugin's log and its guide, [below](#each-provider) |
| **Machine that nobody in the cell explains** (`foreignMachines`) | **stays until an operator removes it** through the runtime. The host takes no new work meanwhile | – | [Uncertain operations and foreign machines](operations.md#uncertain-operations-and-foreign-machines) |
| **Operation journal of the computelet**, one entry for each call that changes something | see below | – | see below |

**The operation journal** is `/var/lib/ectobase/computelet/journal`. The computelet
writes it anew when it starts and after every 1,024 entries, and leaves out what is no
longer needed:

- an answered call of which a newer entry says the same, so repeated calls do not add up;
- a finished call, seven days after it ended. A volume's `Stage` and `Unstage` stay as
  long as the host has a grant of that volume;
- the calls of a live migration, once the machine that they are about was deleted, and
  not before those seven days.

A call whose outcome is unknown has no time limit. It ends with the answer of the
runtime or the plugin, or when an operator
[resolves it](operations.md#uncertain-operations-and-foreign-machines). A
`journal init` and each `journal resolve` leave a line that **stays for good**. If the
host loses power while the file is written, a file `.journal-*` can **stay until
somebody deletes it**; that is safe while the computelet is stopped.

## What stays until somebody removes it

| What | Grows with | Who can remove it |
|---|---|---|
| Fences in central | each epoch of a Machine that ended by a Fence | goes with the Machine |
| Lease of a removed host | each host name ever used | cell admin, [as above](#after-a-host-is-gone-for-good) |
| Machine runtime's report of a removed host | each registration of a host | cell admin, as above |
| Retired host certificates | each retired certificate | cell admin, once it has expired |
| `journal init` and `journal resolve` lines | each use of the command | nobody; they are the record of who did what |
| A holder that core does not know | rare: a restored database, a hold removed by hand | operator, at the backend |
| Records of ended attachments at a provider | each attachment | depends on the provider, [below](#each-provider) |

None of them lets a second writer in, and none stops a running VM. Core's own objects of
these kinds are small and harmless. A record at a provider can become so long that it slows
calls down, or that a Machine cannot recover any more: see the providers' guides.

## Rules for a provider

**What the contract asks.** The [ERI definitions](../eri/proto/ectobase/eri) have the
exact words of each call. For cleaning up they come to this:

1. **OK to a release means that it is done:** no device, no route and no right of that
   attachment is left, and a restart brings none back. If you cannot tell, do not answer
   OK. Core repeats the call.
2. **A release can be repeated,** and it succeeds for something you never had. Only a
   volume whose host has to confirm its writes is refused until it does
   (`RELEASE_REQUIRED`), or until a Fence covers it if the host does not know
   (`RELEASE_UNSURE`). Once the host does, that ends the attachment, also while a Fence
   that covers it still waits for the address of a host.
3. **Remember what was released, and up to which epoch a volume or interface is fenced,**
   so that a late call brings nothing back. A backend keeps that as long as the volume or
   the Machine exists. The record of an interface that was ever delegated to a cell stays
   for good. That of a volume goes with the volume.
4. **A plugin on a host may begin empty at a new boot,** as no device outlives one. If it
   lost its records without a reboot, it says so, and never that there was nothing.
5. **Refuse `DeleteVolume` while there is a holder** (`IN_USE`). Once you accept it, remove
   everything of the volume.

**What we advise.** Core does not check these, but state piles up without them:

6. **Write down first what you are about to make.** After a crash you then find it, and
   finish or remove it.
7. **After a reboot, make nothing in advance.** Make a device when core asks for it.
8. **End the block of a client that could write again only on proof,** never by time: the
   host's word that its client is gone, a check at the backend, or an operator's
   evidence. Say in your guide which of these you support. Do not count on the host's
   word alone: core brings it on the grant. Once the Machine of a lost host was recovered,
   by central or by its cell, the provider has let go of the old grant, and what the host
   says later reaches nobody.
9. **Keep room for a Fence.** A record that is full must not stop the Fence that would cut
   somebody off. So bound what one cell can add to it.
10. **Look for your own leftovers.** Core has no call that asks a volume or network provider
    what it still holds, so nobody else finds them. Remove only what is surely yours, for
    example by a mark on the device, and report the rest.
11. **Show what only an operator can end:** with a condition or a metric, a command that
    lists and ends it, and a section in your guide.

The package [`eri/subject`](../eri/subject) keeps the records of rule 3. It never shortens
its list of released attachments: the provider that uses it decides when a record goes.

## Each provider

What a provider keeps, and who removes it, is in its own guide:

- [Ceph](https://github.com/ectobase/ectobase-provider-ceph/blob/main/docs/operations.md#what-stays-and-who-removes-it):
  blocks on Ceph's blocklist, the records of a volume, cephx users, the plugin's state;
- [evpn](https://github.com/ectobase/ectobase-provider-evpn/blob/main/docs/operations.md#what-stays-and-who-removes-it):
  addresses, routes, the records of interfaces, devices on a host;
- [Cloud Hypervisor](https://github.com/ectobase/ectobase-provider-cloud-hypervisor/blob/main/docs/operations.md#what-stays-and-who-removes-it):
  VM directories, the runtime's records.
