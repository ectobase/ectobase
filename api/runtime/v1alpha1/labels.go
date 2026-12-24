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
	// spec.pluginRef.name); a networkprovider selects its grants by it.
	LabelProvider = "runtime.ectobase.dev/provider"
	// LabelCell carries the name of the cell an instance or grant is placed
	// on (spec.cellRef's); brokers select by it.
	LabelCell = runtimeapi.LabelCell
	// LabelCentralUID, on a cell copy, carries the UID of its central original.
	LabelCentralUID = runtimeapi.LabelCentralUID
	// LabelHost, on a cell instance copy, carries the host the host
	// scheduler bound it to; computelets select their instances by it.
	LabelHost = runtimeapi.LabelHost
)

// FinalizerBroker holds a central grant the broker delivered until its copy
// is gone from the cell, so central never hands the grant's resource
// to another holder while the cell may still use it.
//
// It also holds each volume grant copy the broker delivers, once it is
// being deleted, until the broker carried what its host said
// (AnnotationReleaseStatement) to the central grant and let that go: the
// host's last word outlives the computelet's finalizer.
const FinalizerBroker = "runtime.ectobase.dev/broker"

// AnnotationReleaseStatement, with a binding revision (ReleaseStatementKey),
// carries what the host of that binding of a volume grant said when it let go
// of the volume: a signed ERI release statement, as text (eri/statement). Only
// the storage backend judges it. Whoever carries it does not: it is signed, so
// they cannot forge it, only leave it out, and then the grant waits.
//
// On a cell volume grant copy the host's computelet writes it, once per
// revision, with what its VolumePlugin answered to Unstage; the host never
// stages the grant at that revision again. The broker carries it to the central
// grant, and the volume provider hands every one to the backend with Unpublish
// and AuthorizeHost. None is written if the backend needs no statement, or if
// the host is lost. One below the revision the provider has authorized is of no
// use any more, and is removed.
const AnnotationReleaseStatement = "runtime.ectobase.dev/release-statement."

// AnnotationHolderReleased ("true") records that the cell that held a
// volume grant confirmed its teardown (live-migration plan, LM5).
//
// On a cell volume grant copy, its computelet sets it in the same write
// that drops its finalizer, and only after its host deleted the machine
// (or unplugged the disk) and its VolumePlugin answered Unstage, for a
// copy no holder may take again (its instance is being deleted, or it is
// itself). No other writer sets it: the forced release of a lost host's
// copies drops the finalizer alone.
//
// On a central VolumeAttachment being deleted, the broker sets it from its
// copy before it drops FinalizerBroker, never afterwards. The volume
// provider then unpublishes with holder_released. Central never sets it:
// when the lifecycle controller drops the broker's hold in the cell's
// place (a Fence, a lost target), the grant carries it only if the cell
// had confirmed already. Once set it is never removed.
const AnnotationHolderReleased = "runtime.ectobase.dev/holder-released"

// AnnotationHostExclusionConfirmed, on a Fence with hostExclusionRequired, is
// an operator's word that the lost host cannot write or send any more (it is
// off, was rebooted, or is disconnected); its value says on what evidence. Of
// central's operators on central's Fence, of the cell's admins on a cell's. No
// controller, broker or provider sets it.
const AnnotationHostExclusionConfirmed = "runtime.ectobase.dev/host-exclusion-confirmed"

// FinalizerComputelet holds an instance copy, the network grant copies its
// computelet attached, and the volume grant copies its machine uses, until the
// computelet has released them on its host: detached the interface, and deleted
// the machine or hot-unplugged the disk.
const FinalizerComputelet = "runtime.ectobase.dev/computelet"

// FinalizerNetworkProvider holds a central NetworkAttachment its network
// provider (pkg/networkprovider) prepared, until it withdrew the grant from
// its backend and released what it prepared.
const FinalizerNetworkProvider = "runtime.ectobase.dev/networkprovider"

// FinalizerDelegation keeps the record of a delegated Machine's subjects
// (DelegatedSubjects) true, on two kinds of object:
//   - an assignment, central's and the cell's copy: the record is on it and
//     nowhere else. The instance controller creates central's with it, and the
//     lifecycle controller removes it once the delegation is Revoked. The
//     cell's lifecycle controller sets it on the copy before the first
//     execution, and removes it once the execution's record is empty and no
//     execution is left. Validation refuses a record without it.
//   - a grant of an assignment or an execution, from its create, next to its
//     provider's own finalizer. A grant being deleted that has lost the
//     provider's was released at the backend: whoever deleted it then takes
//     the subject out of the record, and after that removes this one. So a
//     recorded subject without a grant is one whose grant was never created,
//     not one that was released. A grant no entry stands for (its create
//     committed after the entry went) is deleted, and this one removed once
//     the provider's is gone.
const FinalizerDelegation = runtimeapi.FinalizerDelegation

// DefaultHostLeaseNamespace is the cell namespace in which computelets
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

// AnnotationRejectedHosts, on a cell instance copy, lists the hosts whose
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

// VolumeProviderLeaseName is the provider Lease of the volumeprovider that
// serves pool, in the same namespace: "volume-pool.<pool>".
func VolumeProviderLeaseName(pool string) string { return "volume-pool." + pool }

// AnnotationAssessmentSequence, on a provider Lease, is a decimal integer
// that the leading provider raises by one after every completed round of
// host assessments: every report of its provider assessed, and written. A
// round in which the backend answered that it is unavailable is complete,
// and so is one without hosts. It is separate from the renewal, so a
// provider that renews its Lease while its assessments hang stands still
// here. A new leader or process goes on from the stored value: it never
// decreases. Central watches it change, by its own clock.
//
// So three facts stay apart: the Lease's renewTime, that a process serves;
// this, that its assessments progress; each report's Ready, that its
// backend serves the host.
const AnnotationAssessmentSequence = "runtime.ectobase.dev/assessment-sequence"

// FieldManagerHostScheduler is the server-side-apply field manager of a
// cell's host scheduler. It names a writer, it authenticates none: no
// instance is created bound under it or any other (cell allocation and
// fencing design §4.5, B-create).
const FieldManagerHostScheduler = "ectobase-hostscheduler"

// AnnotationPlacedAt is when central's scheduler committed an instance to
// its cell (RFC 3339, the controller manager's clock), written in the same
// apply as spec.cellRef and never changed: the lifecycle controller's
// PlacedBeforeLost compares it with the cell's Lost time (cell-controllers
// spec §3.4, plan A D-A9).
const AnnotationPlacedAt = runtimeapi.AnnotationPlacedAt

// AnnotationHostUID, on a cell grant copy, carries the UID of the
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
