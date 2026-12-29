---
title: "Status and limits"
description: "What works today, what does not, and what is not built yet"
---

# Status and limits

ectobase is a **prototype**. It runs real VMs end to end, but nobody runs it in production, and its APIs change
without a migration path. This page says what works, which limits you have to live with, and what is missing. Read it
before you plan anything with ectobase.

## What works

| You can | More |
|---|---|
| run VMs on Cloud Hypervisor, with disks on Ceph or on the host, and EVPN networks | [Providers](../providers/index.md) |
| fill a disk from an image in an OCI registry, and grow it | [OCI disk artifacts](../providers/disk-artifact.md) |
| run several cells under one central, each with its own API server and etcd | [Central, cells and hosts](../how-it-works/topology.md) |
| keep VMs running, and have cells recover them from a lost host, while central is away | [Failure, fencing and recovery](../how-it-works/failure.md) |
| empty a host, and move VMs within a cell or to another cell | [Moving a Machine](../how-it-works/migration.md) |
| do that live, as an experiment that is off by default | [Live migration](../operate/live-migration.md) |
| take a lost cell out, and take it back | [A lost cell](../operate/lost-cell.md) |
| write and test a provider of your own | [Build a provider](../providers/index.md) |

### What the end-to-end tests show

The suite [ectobase-e2e](https://github.com/ectobase/ectobase-e2e) runs central, two cells with three hosts, Ceph, evpn
and real VMs. Its scenarios run in order on one environment:

| Scenario | What it shows |
|---|---|
| Environment | Every host is Ready through its cell. A cell reaches only its own API server and central's external endpoint: not the services inside central's cluster, not the other cell, and not the Kubernetes that hosts it. Only its agent reaches that, for the Secret with the cell's certificate for central |
| GoldenPath | A Machine with a network and a boot disk from an OCI artifact gets its address by DHCP and answers. Its data survives a power cycle. Its volume is authorized for its own host, and neither another host nor central has the credential |
| CellIsolation | A cell's API server accepts only certificates of its own cell. In central, a cell reads and writes only what is assigned to it, and cannot change an assignment |
| DrainOffline | A Machine moves offline to another host, and a cell moves one off a drained host by itself. Nothing is cut off for it |
| OfflineMigration | A Machine gets a new place in either cell and comes back. A disk that was added to a running VM is staged, is there after a move, and is then unplugged while the VM runs |
| SameHostRecovery | The hypervisor process of a VM is killed, and only the same host fits. The host lets go of the old run, and the VM starts there again with its data, without a Fence |
| TwoNetworks | A Machine with interfaces in two networks gets an address in each and reaches a peer over each |
| ProviderIndependence | While Ceph's or evpn's provider is out, exactly the new Machines that need it wait, and say for what. Running VMs notice nothing. All start by themselves once the provider is back |
| CentralLoss | Central is out for five minutes: its endpoint, API server and controller manager. The VMs run on while a cell agent and a computelet restart. Afterwards nothing has moved, and a power cycle works |
| CellRecoversAlone | Central's API is away, and a host is lost. Its cell cuts the VM off and runs it on another host, with its address and data, before central is back |
| HostLoss | A host loses the connection to its cell. The cell recovers its VM elsewhere, and the VM that is left on the host is cut off. The host comes back by itself and takes Machines again |
| CellDisconnect | A Machine moves offline to the other cell, and the first one has nothing of it any more. Then that other cell is cut off from central until it is Lost. Its VM runs on, and nothing is recovered until an operator confirms the loss. After it is readmitted, it takes Machines again |
| Cleanup | Nothing is left over in central, the cells, Ceph or on the hosts |

A suite of its own shows live moves, within a cell and between cells (`make e2e-live-migration`).

More failures are tested without real VMs, in the test suites of core and in the
[simulator](../providers/simulator.md): hosts and cells that are lost at each step of a live move, most hosts lost at
once, a power loss of a whole cell, schedulers and controllers that change their leader at the worst moment, a cell's
etcd that is restored to an older state, and certificates that are renewed.

## Known limitations

### Moves and recovery

- **Live migration is experimental and off by default.** No combination of providers is qualified for it. A deadlock
  in Cloud Hypervisor ([cloud-hypervisor#9463](https://github.com/cloud-hypervisor/cloud-hypervisor/issues/9463)) can
  hang the hypervisor process of the VM that is sent. The provider makes this rarer, but does not prevent it
  ([the deadlock](https://cloud-hypervisor.ectobase.dev/operate/live-migration/#deadlock)).
- **Nothing recovers from a lost cell without an operator.** Somebody has to
  [confirm](../operate/lost-cell.md#a-lost-cell-confirming-exclusion-and-readmitting) that nothing of the cell runs any
  more, and nothing checks that word. The cell itself goes on without central, but takes nothing new.
- **evpn needs the Kubernetes under central.** Its controller keeps its state there by default. While that cluster is
  out, no interface is cut off or announced, so a cell cannot recover a VM with an evpn interface
  ([another place for the state](https://evpn.ectobase.dev/install/settings/#records)).
- **evpn cuts an old interface off at the other hosts, not at the lost one.** Every host that follows the fabric drops
  the frames of the old holder. A host that is cut off from its route reflectors keeps what it had until it is back, and
  an old route can stay there for up to 30 seconds after the controller changed its leader ([its known gaps](https://evpn.ectobase.dev/how-it-works/limits/#known-gaps)).
- **A volume can stay in use after its Machine was deleted during a live move to another cell.** Three things have to
  meet: the new host is lost before it took over, the Machine is deleted, and an order to the storage that was already
  on its way arrives only after the new host was cut off. There are never two hosts that can write. The volume is free
  once that host is back. If it never comes back,
  [an operator orders the recovery](../operate/volumes.md#a-volume-that-its-last-host-did-not-let-go-of) of the Machine,
  which is still being deleted.

### Placement and changes to a VM

- **A cell reports sums.** They do not prove that one host has everything that a VM needs. Central can choose a cell
  without such a host. The cell then gives the Machine back, and central tries another one.
- **A message does not always name the provider.** If a provider answers but is ready for no host of a cell, central
  passes over the cell without saying which provider it is.
- **Not every machine runtime plugs disks and interfaces into a VM that runs.** It has to promise that the call may be
  repeated (`AttachVolume` and `AttachInterface` in `eri.ectobase.dev/safe-retry`). With another one a new disk or
  interface arrives with the next power cycle. Until then the VM does not move live, only offline.
- **An interface that runs does not change its network.** Another `attachment.ref` comes with the next offline move. To
  change it at once, remove the interface and add it again.

### Providers and credentials

- **Core and providers change together.** A provider for an older core does not work: it must serve the cells directly
  and implement `AssessHosts`, or [nothing that uses it is placed](../operate/providers.md#provider-readiness-and-placement).
  A volume provider must also implement `AuthorizeHost` and return no credential from `Publish`. Each provider's
  repository says which core it needs.
- **Some calls without an answer need an operator.** evpn repeats `Attach` safely, the plugin for disks on the host
  `Stage`, and the Cloud Hypervisor runtime `AttachVolume` and `AttachInterface`. Ceph's volume plugin declares that for nothing
  (`eri.ectobase.dev/safe-retry`). A `CreateMachine` without an answer keeps the host from taking anything new, and
  a power-on holds its VM, until it settles by itself or an operator runs
  `ectobase-computelet journal resolve`
  ([Uncertain operations](../operate/repair-host.md#uncertain-operations-and-foreign-machines)).
- **A host keeps a credential that it already has.** Only the host that a VM is bound to gets one. If the provider
  refuses the host later, the credential disappears from the API, not from the host. Only the storage itself can shut
  it out. What Ceph does is in its guide.
- **Providers of one kind can read each other's grants in central**, as they share one ClusterRole there. They write
  only their own, and no grant in central has a credential. In the cells a provider reads only its own.
- **Do not create a VolumePool anew that has volumes.** A volume provider does not check that a grant is of its pool's
  present registration.
- **Core does not check whether a network binding belongs to its host.** It gives both to the network provider, which
  has to compare them.

## What is not built

| Area | Missing |
|---|---|
| Networks | a second network provider: evpn is the only one, and the next is planned on OVN. Versions of a class. A condition that says that packets arrive |
| Placement | GPUs and other devices, NUMA, hugepages, pinned CPUs. A reservation that central can ask a cell for before it assigns a Machine |
| Availability | room kept free for recoveries, and rules for each VM about restart and recovery |
| Disks | encryption. ERI has a draft for the keys (`KeyManagement`), which nothing uses |
| Size | one central over several etcds or API servers |
| Backups | a way to [take over VMs](../operate/restore.md#restoring-centrals-database) that a central restored from an older backup does not know |

What comes first is in the [roadmap](../contribute/roadmap.md).

## What is not tested

- 24 hours without central, with a drain and a lost host in that time, and past the renewal of DHCP leases, storage
  sessions and credentials
- with real VMs: a host or a cell that is lost during a live move, a move that is cancelled, and a guest that writes
  memory faster than it can be sent
- with real VMs: many hosts lost at once, all hosts of a cell starting at once, and two network providers on one host
- a host that loses the EVPN route reflectors or Ceph for longer than their grace period, and comes back
- load on real hosts: how many hosts a cell and how many VMs a central can take, and what happens when all hosts connect
  again at once
