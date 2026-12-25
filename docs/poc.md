# The cell PoC

Ectobase is a proof of concept. Milestone M1, the cell PoC, runs the
[cell architecture](architecture.md) end to end: one central control
plane and two compute cells, with the real charts and providers (Ceph
for volumes, evpn and a plain Linux bridge for networks, Cloud
Hypervisor for VMs). This page says what works, how to run it, and what
does not work yet. The [roadmap](roadmap.md) says what comes next.

## What works

The end-to-end suite, [ectobase-e2e](https://github.com/ectobase/ectobase-e2e),
is the PoC's acceptance test (milestones M1 to M4). Its scenarios run in order on one environment:

| Scenario | What it shows |
|---|---|
| Environment | Every host is Ready through its cell. Each cell reaches only its own cell-apiserver and central's external endpoint: not the Kubernetes that hosts it, not central's in-cluster Services, not the other cell. |
| GoldenPath | A Machine with a Network, a boot Volume imported from an OCI disk artifact, DHCP, host binding and ping; its data survives a power cycle. The volume grant is authorized for the Machine's host, and no other host reads its credential. |
| CellIsolation | A cell-apiserver accepts only its own cell's certificates. In central, each cell's principal, with the token its broker uses, reads and writes only the objects assigned to its own cell: not another cell's grants or the volume credentials in them, and no cell changes a committed assignment. |
| DrainOffline | A Machine moves offline to another host, and a host drain moves a Machine offline. |
| OfflineMigration | A data volume added to a running VM is staged (not hot-plugged), is present after a power cycle or an offline move, and is then hot-unplugged. |
| SameHostRecovery | The VMM of a Machine is killed, and the only host that fits is the one it ran on: its epoch is fenced and it recovers there with its data, never with two writers on the volume. |
| BridgeNetwork | A second network provider beside evpn: a Machine on its host's bridge gets a DHCP address there, and one with an evpn and a bridge interface uses both. A class that requires host fencing gets no grant from the bridge provider (`HostFencingUnavailable`). |
| ProviderIndependence | An outage of the Ceph or the evpn provider blocks exactly the new Machines that need it, and each says what it waits for. Running VMs notice nothing, and every blocked Machine starts once the provider is back, without an operator. |
| CentralLoss | Central as a whole is down for five minutes (its endpoint, apiserver and controller manager). The VMs keep running, a cell's broker and a computelet restart meanwhile, every cell's execution authority runs out and comes back on its own afterwards, reconciliation resumes, nothing moves, and a power cycle completes. |
| HostLoss | A host loses its cell-apiserver (a partition): it is fenced, its Machine recovers elsewhere, and the VM left on it is cut off. |
| CellDisconnect | An offline move across cells to cell-b, after which the moved instance and its grants are cell-b's alone and the retired ones are gone for cell-a; then cell-b is partitioned from central past its grace: it is Lost, its VM runs on, nothing recovers until an operator confirms the loss, and a readmission gives cell-b its authority back. |
| Cleanup | No leaked holders in central, the cells' allocation records, Ceph or the hosts. |

Placement is direct (M1.5): central selects a `ComputeCell` by its labels,
the Machine's `cellSelector`, its grants' allowed topology, the cell's
network profiles and its capacity per class, and commits the Machine's
instance and grants to it by name and UID; the cell selects the host.
There is no `MachinePool`.

## Cell assignment and the delivery boundary

The committed `spec.cellRef` of a Machine's instance (name and UID) is
its cell assignment (M3; [architecture, Section 7.3](architecture.md#cell-assignment)).
Central alone commits it, and nobody changes it: a move is a new instance
at the next epoch. The instance's grants follow it to the same cell. A cell
reaches in central exactly what is committed to it, reads its instances
and writes only their status, and a cell recreated under a name inherits
nothing. An assignment starts nothing by itself: the cell also needs its
execution authority, the instance's epoch and role, and Ready grants.
What the broker delivers to a cell and reflects back is the table in
[Section 4.2](architecture.md#delivery-boundary). There is no separate
assignment resource.

## Running it

Follow the [ectobase-e2e README](https://github.com/ectobase/ectobase-e2e#readme).
It needs Linux with KVM, rootful Docker and Nix; no sudo. In short:

```
nix develop
make e2e        # make the environment, run the scenarios, remove it
make e2e-up     # make the environment and leave it running
make e2e-down   # remove it
```

A full `make e2e` takes about 36 minutes (on 2026-12-23: 6 minutes to
make the environment, 29 for the scenarios); a first run also builds the
images. With `make e2e-up` you can
create a Machine of your own (a Network, a Volume imported from the
guest artifact and a Machine; the README's *A Machine of your own* has
the manifests), reach its serial console, move it and power it off.

## Topology

Both cells and central run in one kind cluster, each in its own
namespace:

- **Central** (`ectobase-system`): the ectobase apiserver (all API
  groups, aggregated into the kube-apiserver), the controller manager and
  etcd. The central providers run in `ectobase-providers`.
- **cell-a** (`ectobase-cell-a`, two hosts) and **cell-b**
  (`ectobase-cell-b`, one host): each has its own cell-apiserver
  and etcd, broker, cell scheduler and cell controller manager on the
  infra node, and a computelet, the Cloud Hypervisor runtime, the krbd
  volume plugin, the evpn agent and the bridge agent on each of its hosts.

A cell reaches central only through central's external endpoint, and a
NetworkPolicy keeps it away from the hosting Kubernetes: a cell needs
nothing from the cluster that hosts it, which stands in for separate
clusters. See [Deploying ectobase](deployment.md#a-cell) for a cell's
processes and credentials.

## Provider identities

Central admits a provider's facts only from the identity an operator
registered for it ([Provider
identities](deployment.md#provider-identities)): a ServiceAccount in
`ectobase-providers`, by name and UID, named in the `spec.identityRef`
of the provider's VolumePool (Ceph) or NetworkPlugin
(`evpn.ectobase.dev`, `bridge.ectobase.dev`). Core's chart brings the
namespace and the providers' rights. Each provider's chart brings its
ServiceAccount and registers it with a post-install hook Job, which
makes the VolumePool or NetworkPlugin; core's central chart is installed
first. The computelets find the hosts' plugins by their sockets in
`--plugin-dir`. The Cloud Hypervisor runtime runs inside the cell, on
each host, and has no central identity.

## Moves are offline

Live migration is off: Cloud Hypervisor keeps it disabled and Ceph does
not advertise writer handoff unless an operator turns them on, and no
provider combination is qualified ([Live migration
capabilities](deployment.md#live-migration-capabilities)). An explicit
`Live` request is `Blocked`; `Auto` moves offline. Every move, within a
cell or across cells, stops the VM, waits until its host let go of it and
starts it on the target. Scratch disks (`emptyDisk`) do not survive a move.

An experimental opt-in turns live migration on in the end-to-end
environment (`make e2e-live-migration`). A VM with a Ceph volume and an
evpn network then moves between two hosts of a cell; on 2026-12-23 it was
down for 4.1 s.

## Known limitations

- **Live migration is experimental and off by default.** It works in the
  end-to-end environment, but no provider combination is qualified. A
  deadlock in Cloud Hypervisor's device tree locking
  (cloud-hypervisor#9463; see the provider's operations guide, *Known
  issue: the device_tree deadlock*) can hang the source VM's VMM; the
  provider only makes it rarer. Not tested: a failure or a cancellation
  during a move with the real controllers, a live move across cells, and
  a guest that writes memory fast.
- **Core and the providers change together.** Core's M4 contracts have no
  compatibility with older providers: a provider must implement
  `AssessHosts` or nothing that uses it is placed
  ([Provider readiness and placement](deployment.md#provider-readiness-and-placement)),
  a volume provider must implement `AuthorizeHost` and return no
  credential from `Publish`, and a network provider must declare
  `eri.ectobase.dev/subject-fencing` or
  `eri.ectobase.dev/generation-fencing`, or its class must say
  `hostFencing: NotRequired`. Each provider's repository says which core
  it needs.
- **A volume can stay in use after its Machine was deleted during a live move
  to another cell.** Three things have to meet: the new host is lost before the
  takeover, the Machine is deleted, and a promotion that was already on its way
  reaches the storage only after the new cell cut that host off. There are never
  two hosts that can write. The volume is free once that host is back. If it never
  comes back, core has no order yet that frees the volume.
- **A refusal does not always name the provider.** When a provider answers
  but is ready for no host of a cell, central refuses the cell without
  saying which one it is.
- **Some uncertain operations need an operator.** The evpn and the bridge
  plugin declare `eri.ectobase.dev/safe-retry` for `Attach`, so the
  computelet repeats an attach whose answer was lost, and the answer
  settles it. The Cloud Hypervisor runtime and the Ceph volume plugin
  declare it for nothing: such a call to them (for example a
  `CreateMachine`) keeps the host quarantined until it resolves on its own
  or an operator runs
  `ectobase-computelet journal resolve`
  ([Uncertain operations](operations.md#uncertain-operations-and-foreign-machines)).
- **An authorized host keeps its credential.** The volume credential is
  issued only for the host an instance is bound to
  ([Host authorization](deployment.md#host-authorization)). A later
  refusal takes it out of the API, not away from a host that already used
  it: only the storage backend's exclusion does that. What Ceph does is in
  the Ceph provider's operations guide.
- **Providers of one kind are not separated from each other.** They share
  one ClusterRole, so a volume provider can read another pool's grants,
  credentials included, and write their status; the same holds for network
  providers' grants. A volume provider does not check that a grant is of
  its pool's present registration either: do not recreate a VolumePool that
  has volumes.
- **A Machine is not always cut off from the network on its lost host.** With
  `hostFencing: NotRequired`, a lost host that still runs may use the same
  MAC and IP address as the recovered Machine
  ([Host fencing at the network](deployment.md#host-fencing-at-the-network)).
- **evpn cuts a Machine's old interface off at the other hosts, not at the lost one itself.** After a
  Fence, every host that follows the fabric drops the frames of the fenced
  holder. A host that is itself cut off from its route reflectors keeps the
  state it had until it is back, and a stale route can stay at the
  reflectors for up to 30 s after a leader handover (the evpn provider's
  operations guide, *Known gaps*).
- **Core does not check a network binding against its host.** It passes the
  binding and the committed host to the network provider, and checking one
  against the other is the provider's part.
- **Lost-host readmission is manual.** A lost host's record stays
  quarantined until `spec.lostQuarantineUntil` passes or a cell admin
  lowers it after checking that the old incarnation is fenced
  ([Releasing a lost-host quarantine](operations.md#releasing-a-lost-host-quarantine)).
- **Cell capacity is aggregated.** A cell reports its capacity per class
  and the network profiles of its hosts as wholes: they do not prove that
  one host satisfies every capability an instance asks for at once. Such
  an instance is placed on the cell and then waits there unbound
  (`HostScheduled=False`).
- **Disconnected operation is minimal (M2).** Without central, running
  VMs keep running, and a cell's broker and computelets restart without
  disturbing them. A cell starts new execution only under the execution
  authority its broker renews with the heartbeat while it is synchronized
  with central; it runs out within the heartbeat's duration of losing
  either ([Execution authority and a cell's
  loss](deployment.md#execution-authority-and-a-cells-loss)). Nothing
  recovers across a cell's loss on its own: an operator confirms the
  cell's exclusion for that loss, and later readmits it ([A Lost
  cell](operations.md#a-lost-cell-confirming-exclusion-and-readmitting)).
  The confirmation is the operator's claim; the clock skew between a cell
  and central is an assumption (`--max-clock-skew`), not measured; and a
  readmitted cell's hosts may stay blocklisted at Ceph after a `CellLost`
  Fence. Central still owns every epoch advance.
