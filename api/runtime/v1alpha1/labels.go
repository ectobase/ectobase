// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import runtimeapi "github.com/ectobase/ectobase/api/runtime"

const (
	// LabelMachineUID carries the UID of the Machine a runtime object realizes.
	LabelMachineUID = runtimeapi.LabelMachineUID
	// LabelMachine carries the name of that Machine (same namespace).
	LabelMachine = "runtime.ectobase.dev/machine"
	// LabelEpoch carries the realization epoch.
	LabelEpoch = "runtime.ectobase.dev/epoch"
	// LabelProvider carries the network plugin of a network grant (its
	// spec.plugin); a networkprovider selects its grants by it.
	LabelProvider = "runtime.ectobase.dev/provider"
	// LabelPool carries the pool an instance or grant is placed on; brokers select by it.
	LabelPool = runtimeapi.LabelPool
	// LabelCentralUID, on a pool-cluster copy, carries the UID of its central original.
	LabelCentralUID = "runtime.ectobase.dev/central-uid"
	// LabelHost, on a pool-cluster instance copy, carries the host the host
	// scheduler bound it to; computelets select their instances by it.
	LabelHost = runtimeapi.LabelHost
)

// FinalizerBroker holds a central grant the broker delivered until its copy
// is gone from the pool cluster, so central never hands the grant's resource
// to another holder while the pool may still use it.
const FinalizerBroker = "runtime.ectobase.dev/broker"

// FinalizerComputelet holds an instance copy, the network grant copies its
// computelet attached, and the volume grant copies its machine uses, until the
// computelet has released them on its host: detached the interface, and deleted
// the machine or hot-unplugged the disk.
const FinalizerComputelet = "runtime.ectobase.dev/computelet"

// FinalizerNetworkProvider holds a central NetworkAttachment its network
// provider (pkg/networkprovider) prepared, until it withdrew the grant from
// its backend and released what it prepared.
const FinalizerNetworkProvider = "runtime.ectobase.dev/networkprovider"

// DefaultHostLeaseNamespace is the pool-cluster namespace in which computelets
// renew their hosts' Leases, one per Host and named after it, unless
// configured otherwise.
const DefaultHostLeaseNamespace = "ectobase-system"

// DefaultElectionNamespace is the cell's namespace of leader-election Leases:
// a host may renew only its own Lease in DefaultHostLeaseNamespace, so no
// host name can ever address an election Lease (cell-apiserver spec §3.3).
const DefaultElectionNamespace = "ectobase-election"

// LabelLiveMigration, on a Host, is "true" when its MachineRuntime supports
// live migration; the computelet sets it from GetInfo.
const LabelLiveMigration = "runtime.ectobase.dev/live-migration"

// LabelMigrationGroup, on a Host, carries its MachineRuntime's migration
// group: live migration works between hosts of one group. The computelet sets
// it from GetInfo.
const LabelMigrationGroup = "runtime.ectobase.dev/migration-group"

// HostCapabilityLiveMigration is the host capability, in a central
// instance's status.hostCapabilities, of a host labelled live-migration=true.
const HostCapabilityLiveMigration = "live-migration"

// AnnotationRejectedHosts, on a pool instance copy, lists the hosts whose
// computelet rejected it for want of room (comma-separated, sorted). The host
// scheduler writes it, under a field manager of its own, before it takes
// the binding back, and never binds the copy to one of them again: each
// released, and so tombstoned, the holders it had acquired there (the
// interfaces it attached, the volumes it staged).
const AnnotationRejectedHosts = "runtime.ectobase.dev/rejected-hosts"

// DefaultProviderLeaseNamespace is the central namespace in which every
// networkprovider renews its provider Lease (ProviderLeaseName).
const DefaultProviderLeaseNamespace = "ectobase-system"

// ProviderLeaseName is the Lease a networkprovider serving plugin renews
// while it leads: "network-plugin.<plugin>". A Pending grant of a plugin
// without a live one is NoProvider.
func ProviderLeaseName(plugin string) string { return "network-plugin." + plugin }

// FieldManagerHostScheduler is the server-side-apply field manager of a
// cell's host scheduler. It names a writer, it authenticates none: no
// instance is created bound under it or any other (cell allocation and
// fencing design §4.5, B-create).
const FieldManagerHostScheduler = "ectobase-hostscheduler"

// AnnotationPlacedAt is when central's scheduler committed an instance to
// its pool (RFC 3339, the controller manager's clock), written in the same
// apply as spec.poolRef and never changed: the lifecycle controller's
// PlacedBeforeLost compares it with the pool's Lost time (cell-controllers
// spec §3.4, plan A D-A9).
const AnnotationPlacedAt = runtimeapi.AnnotationPlacedAt

// AnnotationHostUID, on a pool-cluster grant copy, carries the UID of the
// Host incarnation its host label names. The cell scheduler sets and
// removes it in the same write as the label, and it never changes while
// the label is set (cell allocation and fencing design §4.14).
const AnnotationHostUID = runtimeapi.AnnotationHostUID

// AnnotationJournal, on a host Lease, names the operation journal its host
// is expected to keep, <journalID>/<generation> (cell allocation and
// fencing design §4.19, T5): the evidence of a journal lives outside its
// filesystem. The hypervisor sets it when absent and raises its
// generation; only a cell admin changes its journal or removes it.
const AnnotationJournal = "runtime.ectobase.dev/journal"

// AnnotationLost, on a host Lease, is the hostwatch's decision that the
// incarnation the Lease's holder names is lost (cell allocation and
// fencing design §4.21): <hostUID>/<sessionUID>@<resourceVersion>, the
// holder it saw unrenewed and the Lease's resourceVersion it saw. The cell
// controller manager adds it, and the cell admits it only while the Lease
// is still at that resourceVersion, a check the commit's compare-and-swap
// on the Lease carries: the decision and every renewal serialize on the
// Lease, and exactly one of them wins. The cell then refuses every write
// of that incarnation's computelet to the Lease, and admits the Host's
// Lost only while its Lease carries the marker. No host sets, changes or
// removes it; a cell admin removes it (or deletes the Lease) to put the
// same incarnation back in service, and a new incarnation's holder leaves
// it naming an incarnation that is gone.
const AnnotationLost = "runtime.ectobase.dev/lost"

// ProviderNamespace is central's namespace of provider identities: a
// VolumePool's or NetworkPlugin's spec.identityRef names a ServiceAccount
// of it, by name and UID (cell allocation and fencing design §4.26).
const ProviderNamespace = "ectobase-providers"
