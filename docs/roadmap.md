# Roadmap

Ectobase is a proof of concept. The milestones below take the
[cell architecture](architecture.md) from the cell PoC to an engineering
preview. Each one ends with a demonstrated outcome, not a feature list.

## M1: the cell PoC (done)

One central control plane and two cells in one cluster, with the real
Ceph, evpn and Cloud Hypervisor providers: Machines with networks and
persistent volumes, offline moves within and across cells, host and cell
loss with fencing and recovery, and VMs that run on through a central
outage. [The cell PoC](poc.md) has what works, how to run it and the
known limitations.

## M1.5: direct cell placement (done)

The `ComputeCell` is central's only unit of compute placement, capacity,
lifecycle and failure handling: central selects a cell by its labels,
network profiles and capacity, and the cell selects a host. `MachinePool`
is gone, and with it the 1:1 binding of a pool to a cell; instances and
grants are committed to a cell by name and UID, so a cell recreated under
a name inherits nothing. Host groupings inside a cell stay the cell's own
until a capability contract exposes them (a cell-local resource such as a
host group, if ever needed).

## M2: disconnected operation (done)

A cell gets the minimal execution authority it needs while central is
unreachable: it keeps guests running, observes and cleans up, and refuses
what needs authority it does not have (new starts, migration promotions,
cross-cell recovery, reassignment without confirmed exclusion). Recovery
stays conservative. The outcome is a central outage demonstrated end to
end, beyond the three minutes M1 shows.

In core: the cell's execution authority, renewed with its heartbeat while
its broker is synchronized with central, gates every binding and
activation in the cell; central declares a cell's loss by a marker on its
heartbeat Lease; a Lost cell's Machines wait for the operator's
confirmation of that loss, and its readmission is explicit. The
end-to-end suite demonstrates it (CentralLoss, CellDisconnect).

## M3: cell assignment and delivery boundary (done)

The committed, immutable `spec.cellRef` of each MachineInstance (the
cell's name and UID) is the authoritative cell assignment, and grants
follow it; there is no separate assignment resource. Central enforces
the contract (only central commits, nothing changes a commitment, a move
is a new instance at the next epoch, a recreated cell inherits nothing,
and an assignment alone authorizes no execution), and the boundary of
what the broker delivers to a cell and reflects back is documented and
held by central's admission and storage boundary (architecture,
Sections 4.2 and 7.3). The end-to-end suite checks the isolation with
the broker's own credential, across a cross-cell move too.

## M4: provider modularity

The provider contracts become complete: per-host readiness
(`AssessHosts`) in each provider, discovery and registration of plugins
without manual steps, credentials issued only once authorized (Ceph's
deferred authorization), safe retry declared by the providers, host scope
enforced, and provider APIs that evolve independently of core.

## M5: cell autonomy

The cell runs its own lifecycle: a cell-owned lifecycle record, the
Reserve/Commit allocation protocol, and stronger execution authority, so
that a cell can recover and move Machines within its assignment without
central (architecture, Sections 7.1 to 7.4).

Revisit a separate cell assignment resource (a `CellAssignment`) only if
autonomous cell-local lifecycle needs an ownership lifetime independent
of a MachineInstance: ownership across several local instance epochs, a
delegated budget or set of permitted operations, autonomous host
recovery without a central replacement instance, or a durable cross-cell
transfer record. Even then, consider extending Machine or MachineInstance
first.

## M6: engineering preview

High-availability qualification of central and the cells, operational
tooling, benchmarks (placement throughput, failover, etcd), and failure
testing across the matrix in the architecture's Section 7.8 and the
required failure-injection tests of Section 10.

## Live-migration qualification, in parallel

Live migration stays off until a provider combination is qualified. For
Cloud Hypervisor: the device_tree deadlock fixed upstream or patched,
paused receive, and a migration watchdog. For Ceph: writer handoff; for
evpn: identity transfer. Each combination is qualified on its own and
then enabled; the end-to-end suite then gets its live-migration scenarios
back, including a live cross-cell move.
