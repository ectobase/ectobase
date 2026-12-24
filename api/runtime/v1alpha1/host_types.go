// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// HostSpec is what a host offers to instances.
type HostSpec struct {
	// Resources are the cpu and memory the host offers, configured on its computelet.
	Resources corev1.ResourceList `json:"resources"`
	// Drain, set by the operator, binds nothing new to the host and asks the
	// instances bound to it to migrate away.
	// +optional
	Drain bool `json:"drain,omitempty"`
}

// HostStatus is reported by the host's computelet (Ready, addresses) and the hostwatch (Lost, Drained).
type HostStatus struct {
	// HostGeneration names the present stretch of the host's work. The
	// computelet writes it before it renews the host's Lease or does any work,
	// by a compare-and-swap, and takes another one when the host restarted, or
	// when this one has ended and it let go of everything under it. What is
	// bound to the host is bound under one generation, and is never started
	// under another.
	// +optional
	HostGeneration *HostGeneration `json:"hostGeneration,omitempty"`
	// EndedHostGeneration is a generation of the host that is over although
	// the host may still have worked under it. If it is the present one,
	// nothing may start on the host until it takes another. The hostwatch
	// writes it, or the host itself if it does not work under the name shown
	// (after a restore of the cell), and only with the present generation's name.
	// It never says that the host is cut off.
	// +optional
	EndedHostGeneration string `json:"endedHostGeneration,omitempty"`
	// ReturnedFrom is the loss that the host has returned from: the lost marker
	// of its Lease (AnnotationLost), which its computelet writes here once it
	// works again, and once it let go of everything if its generation has ended.
	// The hostwatch then takes Lost off the Host, and the marker off the Lease.
	// It says nothing about another loss, whose marker is another one.
	// +optional
	ReturnedFrom string `json:"returnedFrom,omitempty"`
	// Addresses are the host's storage-network (underlay) addresses, each a
	// plain IP, never a CIDR, written by its computelet on every heartbeat: its
	// configured storage addresses, or else its global unicast addresses.
	// A lost host is fenced at them (Fence spec.hostAddresses), so a client
	// of the shared backends on it that comes back is cut off as a whole.
	// +optional
	// +listType=atomic
	Addresses []string `json:"addresses,omitempty"`
	// NetworkPlugins are the network plugins the host has, written by its
	// computelet: one per socket that passed its check, but none whose name
	// two sockets report.
	// +optional
	// +listType=map
	// +listMapKey=name
	NetworkPlugins []NetworkPlugin `json:"networkPlugins,omitempty"`
	// VolumePlugins are the volume plugins the host has, written by its
	// computelet: one per plugin name, and none whose name two sockets
	// report. The host serves a driver when exactly one entry supports it,
	// is Ready and does not list it ambiguous.
	// +optional
	// +listType=map
	// +listMapKey=name
	VolumePlugins []VolumePlugin `json:"volumePlugins,omitempty"`
	// LostAt is when the hostwatch last declared the host Lost, by its clock.
	// It outlives the Lost condition: the host scheduler binds nothing to the
	// host until LostAt plus the lost-host quarantine (the cell's
	// CellConfiguration spec.lostHostQuarantine), even once the host has
	// returned and is Ready again. A storage backend may still
	// blocklist the lost host's addresses until then, and fencing does not
	// lift that.
	// +optional
	LostAt *metav1.Time `json:"lostAt,omitempty"`
	// QuarantineUntil is the end of the host's quarantine as the hostwatch
	// stamped it when it last declared the host Lost, by its clock: LostAt
	// plus the quarantine then in force, never earlier than a stamp before.
	// The host stays in quarantine until the later of QuarantineUntil and
	// LostAt plus the quarantine now in force, so a cell admin shortening
	// the quarantine never shortens the protection of a host already in it,
	// and lengthening it extends that protection. Only the hostwatch writes
	// it.
	// +optional
	QuarantineUntil *metav1.Time `json:"quarantineUntil,omitempty"`
	// Inventory is the runtime inventory of the host's current session,
	// written by its computelet (cell allocation and fencing design §4.19):
	// the evidence that clears an inventory quarantine of its record.
	// +optional
	Inventory *HostInventory `json:"inventory,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// HostGeneration is one stretch of a host's work.
type HostGeneration struct {
	// Name is random, used once, and a label value.
	Name string `json:"name"`
	// BootID is the kernel's boot ID of the boot that the name is for.
	BootID string `json:"bootID"`
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Host is one host of a cell, registered by its computelet. Its labels are
// topology.
type Host struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   HostSpec   `json:"spec,omitempty"`
	Status HostStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// HostList is a list of Host objects.
type HostList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []Host `json:"items"`
}

// NetworkPlugin is a network plugin a host has, as its computelet found it
// on a socket in its --plugin-dir.
type NetworkPlugin struct {
	// Name is the plugin name, the socket's Identity provider.
	Name string `json:"name"`
	// Attributes are the plugin's typed attributes, which classes select by.
	// +optional
	Attributes map[string]NetworkPluginAttribute `json:"attributes,omitempty"`
	// DeviceKinds are the kinds the host realizes through the plugin: those
	// it advertises that the host's MachineRuntime consumes.
	// +optional
	// +listType=set
	DeviceKinds []DeviceKind `json:"deviceKinds,omitempty"`
	// Capacity is how many NICs the plugin takes on the host; 0 is none,
	// unless unlimited.
	// +optional
	Capacity int64 `json:"capacity,omitempty"`
	// Unlimited says the plugin takes any number of NICs: only this marker
	// means unlimited, never a capacity of 0. Not set with a capacity.
	// +optional
	Unlimited bool `json:"unlimited,omitempty"`
	// Ready: the plugin passed its last check. Its entry stays, with what it
	// supports, while it does not; no NIC is placed or attached meanwhile.
	Ready bool `json:"ready"`
}

// VolumePlugin is a volume plugin a host has, as its computelet found it.
// An entry stays while the plugin fails its check: Ready says so, and what
// the plugin supports does not change with it.
type VolumePlugin struct {
	// Name is the plugin name, the socket's Identity provider.
	Name string `json:"name"`
	// Drivers are the volume connection drivers the plugin supports
	// (eri.ectobase.dev/volume-drivers).
	// +listType=set
	Drivers []string `json:"drivers"`
	// AmbiguousDrivers are those of Drivers that another plugin of the host
	// claims too. No volume is dispatched to either plugin by such a driver.
	// An attachment made before keeps the plugin that made it, by name.
	// +optional
	// +listType=set
	AmbiguousDrivers []string `json:"ambiguousDrivers,omitempty"`
	// Ready: the plugin passed its last check.
	Ready bool `json:"ready"`
	// InstanceID is the plugin's process (Identity instance_id) at its last
	// answer, for diagnosis. Another one is a restart, which invalidates no
	// attachment: nothing is keyed on it.
	// +optional
	InstanceID string `json:"instanceID,omitempty"`
}

// HostInventory is a computelet session's runtime inventory (cell
// allocation and fencing design §4.19).
type HostInventory struct {
	// HostUID is the Host incarnation it was taken for.
	HostUID types.UID `json:"hostUID"`
	// SessionUID is the computelet session that took it, as in the host
	// Lease's holder.
	SessionUID string `json:"sessionUID"`
	// Sequence increases strictly within a session.
	Sequence   int64       `json:"sequence"`
	ObservedAt metav1.Time `json:"observedAt"`
	// Journal mirrors the host Lease's journal annotation.
	// +optional
	Journal *InventoryJournal `json:"journal,omitempty"`
	// AllocationNonce echoes the record's quarantine.inventoryNonce.
	// +optional
	AllocationNonce string `json:"allocationNonce,omitempty"`
	// Machines are listed, Explained of them map to an entry of this
	// incarnation.
	Machines  int32 `json:"machines"`
	Explained int32 `json:"explained"`
	// ForeignMachines are at most 64.
	// +optional
	// +listType=atomic
	ForeignMachines []ForeignMachine `json:"foreignMachines,omitempty"`
	// ForeignAttachments are open attachments of no explained copy.
	// +optional
	// +listType=atomic
	ForeignAttachments []ForeignAttachment `json:"foreignAttachments,omitempty"`
	// UnresolvedOperations are runtime operations of uncertain outcome.
	// +optional
	// +listType=atomic
	UnresolvedOperations []UnresolvedOperation `json:"unresolvedOperations,omitempty"`
	// Resolutions are the last 16 operator resolutions of the journal.
	// +optional
	// +listType=atomic
	Resolutions []InventoryResolution `json:"resolutions,omitempty"`
}

// InventoryJournal names a computelet's operation journal.
type InventoryJournal struct {
	JournalID  string `json:"journalID"`
	Generation int64  `json:"generation"`
}

// ForeignMachine is a machine no entry of the incarnation explains.
type ForeignMachine struct {
	ID string `json:"id"`
	// +optional
	Name string `json:"name,omitempty"`
	// +optional
	CPU *resource.Quantity `json:"cpu,omitempty"`
	// +optional
	Memory *resource.Quantity `json:"memory,omitempty"`
	// Reason is NoCopy, OtherIncarnation, NoEntry or Mismatch.
	Reason string `json:"reason"`
}

// ForeignAttachment is an open attachment of no explained copy.
type ForeignAttachment struct {
	// Kind is Network or Volume.
	Kind   string `json:"kind"`
	Plugin string `json:"plugin,omitempty"`
	Target string `json:"target"`
	// +optional
	Session string `json:"session,omitempty"`
}

// UnresolvedOperation is a journal entry of uncertain outcome.
type UnresolvedOperation struct {
	Entry  int64  `json:"entry"`
	Op     string `json:"op"`
	Target string `json:"target"`
	// +optional
	Session string      `json:"session,omitempty"`
	Since   metav1.Time `json:"since"`
}

// InventoryResolution is an operator's audited resolution of an uncertain
// journal entry (`ectobase-computelet journal resolve`).
type InventoryResolution struct {
	Entry int64  `json:"entry"`
	Op    string `json:"op"`
	// Outcome is absent or present.
	Outcome  string      `json:"outcome"`
	Operator string      `json:"operator"`
	Reason   string      `json:"reason"`
	At       metav1.Time `json:"at"`
	// +optional
	BootID string `json:"bootID,omitempty"`
}
