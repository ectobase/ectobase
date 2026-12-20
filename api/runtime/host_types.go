// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// HostSpec is what a host offers to instances.
type HostSpec struct {
	// Resources are the cpu and memory the host offers, configured on its computelet.
	Resources corev1.ResourceList
	// Drain, set by the operator, binds nothing new to the host and asks the
	// instances bound to it to migrate away.
	Drain bool
}

// HostStatus is reported by the host's computelet.
type HostStatus struct {
	// Addresses are the host's storage-network addresses, each a plain IP,
	// never a CIDR, written by its computelet.
	Addresses []string
	// NetworkPlugins are the network plugins the host has, written by its
	// computelet: one per socket that passed its check, but none whose name
	// two sockets report.
	NetworkPlugins []NetworkPlugin
	// LostAt is when the hostwatch last declared the host Lost. The host
	// scheduler binds nothing to it until LostAt plus the lost-host
	// quarantine.
	LostAt *metav1.Time
	// QuarantineUntil is the quarantine's end the hostwatch stamped when it
	// last declared the host Lost; the host stays in quarantine until the
	// later of it and LostAt plus the quarantine now in force.
	QuarantineUntil *metav1.Time
	// LostLeaseResourceVersion is the resourceVersion of the host's Lease
	// at which the hostwatch last declared the host Lost: the Lease it saw
	// unrenewed for its duration plus the grace period, by its own clock.
	// The cell admits a Lost declaration only while the Lease is still at
	// it (cell allocation and fencing design §4.21, §4.28).
	LostLeaseResourceVersion string
	// Inventory is the runtime inventory of the host's current session,
	// written by its computelet (cell allocation and fencing design §4.19):
	// the evidence that clears an inventory quarantine of its record.
	Inventory  *HostInventory
	Conditions []metav1.Condition
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Host is one host of a pool, registered by its computelet. Its
// runtime.ectobase.dev/pool label names the pool; its other labels are topology.
type Host struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   HostSpec
	Status HostStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// HostList is a list of Host objects.
type HostList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []Host
}

// NetworkPlugin is a network plugin a host has, as its computelet found it
// on one of its --network-plugin-endpoint sockets.
type NetworkPlugin struct {
	// Name is the plugin name, the socket's Identity provider.
	Name string
	// Attributes are the plugin's typed attributes, which classes select by.
	Attributes map[string]NetworkPluginAttribute
	// DeviceKinds are the kinds the host realizes through the plugin: those
	// it advertises that the host's MachineRuntime consumes.
	DeviceKinds []DeviceKind
	// Capacity is how many NICs the plugin takes on the host; 0 is none,
	// unless Unlimited.
	Capacity int64
	// Unlimited says the plugin takes any number of NICs (B7.4b review,
	// I5): only this marker means unlimited, never a Capacity of 0.
	Unlimited bool
}

// HostInventory is a computelet session's runtime inventory (cell
// allocation and fencing design §4.19).
type HostInventory struct {
	// HostUID is the Host incarnation it was taken for.
	HostUID types.UID
	// SessionUID is the computelet session that took it, as in the host
	// Lease's holder.
	SessionUID string
	// Sequence increases strictly within a session.
	Sequence   int64
	ObservedAt metav1.Time
	// Journal mirrors the host Lease's journal annotation.
	Journal *InventoryJournal
	// AllocationNonce echoes the record's quarantine.inventoryNonce.
	AllocationNonce string
	// Machines are listed, Explained of them map to an entry of this
	// incarnation.
	Machines  int32
	Explained int32
	// ForeignMachines are at most 64.
	ForeignMachines []ForeignMachine
	// ForeignAttachments are open attachments of no explained copy.
	ForeignAttachments []ForeignAttachment
	// UnresolvedOperations are runtime operations of uncertain outcome.
	UnresolvedOperations []UnresolvedOperation
	// Resolutions are the last 16 operator resolutions of the journal.
	Resolutions []InventoryResolution
}

// InventoryJournal names a computelet's operation journal.
type InventoryJournal struct {
	JournalID  string
	Generation int64
}

// ForeignMachine is a machine no entry of the incarnation explains.
type ForeignMachine struct {
	ID     string
	Name   string
	CPU    *resource.Quantity
	Memory *resource.Quantity
	// Reason is NoCopy, OtherIncarnation, NoEntry or Mismatch.
	Reason string
}

// ForeignAttachment is an open attachment of no explained copy.
type ForeignAttachment struct {
	// Kind is Network or Volume.
	Kind    string
	Plugin  string
	Target  string
	Session string
}

// UnresolvedOperation is a journal entry of uncertain outcome.
type UnresolvedOperation struct {
	Entry   int64
	Op      string
	Target  string
	Session string
	Since   metav1.Time
}

// InventoryResolution is an operator's audited resolution of an uncertain
// journal entry (`ectobase-computelet journal resolve`).
type InventoryResolution struct {
	Entry int64
	Op    string
	// Outcome is absent or present.
	Outcome  string
	Operator string
	Reason   string
	At       metav1.Time
	BootID   string
}
