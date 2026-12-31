// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// HostSpec is what the host offers.
type HostSpec struct {
	// Resources are the cpu and memory that the host offers to VMs, as its computelet is
	// configured.
	Resources corev1.ResourceList `json:"resources"`
	// Drain, set by an operator, places nothing new on the host and moves away what runs
	// there.
	// +optional
	Drain bool `json:"drain,omitempty"`
}

// HostStatus is written by the host's computelet, and for the conditions Lost and Drained
// by the cell controller manager.
type HostStatus struct {
	// HostGeneration names the present stretch of the host's work. The host takes a new
	// one when it boots, and when the present one was ended and it has let go of
	// everything. What is bound to the host is bound under one generation, and never
	// starts under another.
	// +optional
	HostGeneration *HostGeneration `json:"hostGeneration,omitempty"`
	// EndedHostGeneration is a generation that is over, although the host may still have
	// worked under it. If it is the present one, nothing starts on the host until it takes
	// a new one. It does not say that the host is cut off.
	// +optional
	EndedHostGeneration string `json:"endedHostGeneration,omitempty"`
	// ReturnedFrom says which loss the host has returned from: the value of
	// runtime.ectobase.dev/lost on its Lease. The host writes it once it works again. If
	// its generation was ended, it first lets go of everything. The cell controller
	// manager then takes back Lost.
	// +optional
	ReturnedFrom string `json:"returnedFrom,omitempty"`
	// Addresses are the storage addresses of the host, as plain IP addresses: those that
	// its computelet is configured with, or else all of its global ones. If the host is
	// lost, the storage backends cut it off by them.
	// +optional
	// +listType=atomic
	Addresses []string `json:"addresses,omitempty"`
	// ConsoleAddress is where the computelet serves the consoles of the host's VMs to the
	// cell's API server, as IP:PORT. Empty: consoles are not switched on at this host.
	// +optional
	ConsoleAddress string `json:"consoleAddress,omitempty"`
	// NetworkPlugins are the network plugins that the host has. If two report the same
	// name, neither is listed.
	// +optional
	// +listType=map
	// +listMapKey=name
	NetworkPlugins []NetworkPlugin `json:"networkPlugins,omitempty"`
	// VolumePlugins are the volume plugins that the host has. If two report the same name,
	// neither is listed. The host serves a volume driver if exactly one ready plugin
	// supports it.
	// +optional
	// +listType=map
	// +listMapKey=name
	VolumePlugins []VolumePlugin `json:"volumePlugins,omitempty"`
	// Inventory is the list of what the host's machine runtime and plugins really have,
	// compared with what they should have.
	// +optional
	Inventory *HostInventory `json:"inventory,omitempty"`
	// TrustNumber is the number of the set of CAs by which the host checks another host in
	// a live migration. 0 means none. A host that can migrate live and is behind its cell
	// (status.trustConfirmed of the CellIdentity) is not Ready.
	// +optional
	TrustNumber int64 `json:"trustNumber,omitempty"`
	// Conditions are Ready, Lost, Drained, NetworkPluginsReady, VolumePluginsReady,
	// InventoryComplete and ForeignMachines.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// HostGeneration is one stretch of a host's work.
type HostGeneration struct {
	// Name is random and used only once.
	Name string `json:"name"`
	// BootID is the kernel's ID of the boot that it belongs to.
	BootID string `json:"bootID"`
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Host is one host of a cell. Its computelet registers it. The labels say where it is, and
// a Machine's constraints can go by them.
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

// NetworkPlugin is a network plugin on a host, as the computelet found it.
type NetworkPlugin struct {
	// Name of the plugin, as it reports it.
	Name string `json:"name"`
	// Attributes of the plugin. A NetworkAttachmentClass can select by them.
	// +optional
	Attributes map[string]NetworkPluginAttribute `json:"attributes,omitempty"`
	// DeviceKinds are the kinds of device that the plugin makes and that the host's
	// machine runtime can give to a VM.
	// +optional
	// +listType=set
	DeviceKinds []DeviceKind `json:"deviceKinds,omitempty"`
	// Capacity is how many interfaces the plugin takes on this host. 0 means none, unless
	// unlimited is set.
	// +optional
	Capacity int64 `json:"capacity,omitempty"`
	// Unlimited: the plugin takes any number of interfaces. Capacity is not set then.
	// +optional
	Unlimited bool `json:"unlimited,omitempty"`
	// Ready: the plugin passes its check. One that fails it a few times in a row
	// (--probe-failure-threshold of the computelet) is not ready until it passes again.
	// Its entry stays, and nothing new is placed with it.
	Ready bool `json:"ready"`
}

// VolumePlugin is a volume plugin on a host, as the computelet found it.
type VolumePlugin struct {
	// Name of the plugin, as it reports it.
	Name string `json:"name"`
	// Drivers are the volume drivers that the plugin supports.
	// +listType=set
	Drivers []string `json:"drivers"`
	// AmbiguousDrivers are those drivers that another plugin of the host supports too. No
	// volume is attached with them. What is already attached stays with the plugin that
	// did it.
	// +optional
	// +listType=set
	AmbiguousDrivers []string `json:"ambiguousDrivers,omitempty"`
	// Ready: the plugin passes its check, as in networkPlugins. While it does not, its
	// entry stays.
	Ready bool `json:"ready"`
	// InstanceID names the running process of the plugin. It changes when the plugin
	// restarts, which affects no volume.
	// +optional
	InstanceID string `json:"instanceID,omitempty"`
}

// HostInventory is what a computelet found on its host: the VMs that the machine runtime
// has, and how many of them the host's allocation record explains.
type HostInventory struct {
	// HostUID is the UID of the Host that it was taken for.
	HostUID types.UID `json:"hostUID"`
	// SessionUID names the run of the computelet that took it.
	SessionUID string `json:"sessionUID"`
	// Sequence rises with every report of that run.
	Sequence int64 `json:"sequence"`
	// ObservedAt is when it was taken.
	ObservedAt metav1.Time `json:"observedAt"`
	// Journal is the operation journal that the computelet uses.
	// +optional
	Journal *InventoryJournal `json:"journal,omitempty"`
	// AllocationNonce repeats quarantine.inventoryNonce of the host's allocation record.
	// So it is clear that the inventory was taken after the quarantine began.
	// +optional
	AllocationNonce string `json:"allocationNonce,omitempty"`
	// Machines is how many VMs the machine runtime has.
	Machines int32 `json:"machines"`
	// Explained is how many of them have an entry in the host's allocation record.
	Explained int32 `json:"explained"`
	// ForeignMachines are the others, 64 at most.
	// +optional
	// +listType=atomic
	ForeignMachines []ForeignMachine `json:"foreignMachines,omitempty"`
	// ForeignAttachments are open attachments the host cannot account for.
	// An explained VM accounts for its attachments. A bound copy's slot and
	// held grant account for its NIC even before the VM exists.
	// +optional
	// +listType=atomic
	ForeignAttachments []ForeignAttachment `json:"foreignAttachments,omitempty"`
	// UnresolvedOperations are calls to the runtime or a plugin of which nobody knows
	// whether they took effect.
	// +optional
	// +listType=atomic
	UnresolvedOperations []UnresolvedOperation `json:"unresolvedOperations,omitempty"`
	// Resolutions are the last 16 of such calls that an operator has resolved.
	// +optional
	// +listType=atomic
	Resolutions []InventoryResolution `json:"resolutions,omitempty"`
}

// InventoryJournal names an operation journal: the file in which a host notes each call to
// its runtime before it makes it.
type InventoryJournal struct {
	// JournalID is the ID of the journal. It is random, and made with the journal.
	JournalID string `json:"journalID"`
	// Generation rises each time the file is written anew without its finished calls. So
	// an older copy of it is noticed.
	Generation int64 `json:"generation"`
}

// ForeignMachine is a VM on the host that ectobase cannot explain. It is left as it is.
type ForeignMachine struct {
	// ID of the VM in the machine runtime.
	ID string `json:"id"`
	// Name is the UID of the Machine that the VM says it belongs to.
	// +optional
	Name string `json:"name,omitempty"`
	// CPU of the VM, if known.
	// +optional
	CPU *resource.Quantity `json:"cpu,omitempty"`
	// Memory of the VM, if known.
	// +optional
	Memory *resource.Quantity `json:"memory,omitempty"`
	// Reason why it is foreign:
	//
	//   - NoCopy: no instance of this host belongs to it.
	//   - OtherIncarnation: its instance, or the allocation record, belongs to an earlier
	//     Host of the same name.
	//   - NoEntry: its instance has no entry in the allocation record.
	//   - Mismatch: its instance or entry names another Machine or epoch.
	Reason string `json:"reason"`
}

// ForeignAttachment is a volume or interface the host cannot account for.
type ForeignAttachment struct {
	// Kind is Network or Volume.
	Kind string `json:"kind"`
	// Plugin is the plugin that attached it.
	Plugin string `json:"plugin,omitempty"`
	// Target names the attachment.
	Target string `json:"target"`
	// Session names the run of the computelet that attached it.
	// +optional
	Session string `json:"session,omitempty"`
}

// UnresolvedOperation is a call of which nobody knows whether it took effect, for example
// because the host stopped before the answer came.
type UnresolvedOperation struct {
	// Entry is its number in the journal.
	Entry int64 `json:"entry"`
	// Op is the name of the call, such as CreateMachine.
	Op string `json:"op"`
	// Target is what the call was about.
	Target string `json:"target"`
	// MachineUID is the UID of the Machine that the call was about. It is empty if the
	// host has no instance of it any more.
	// +optional
	MachineUID types.UID `json:"machineUID,omitempty"`
	// Epoch is the epoch of that instance.
	// +optional
	Epoch int64 `json:"epoch,omitempty"`
	// Attachment is the NetworkAttachment that the call was about, if any.
	// +optional
	Attachment string `json:"attachment,omitempty"`
	// Session names the run of the computelet that made the call.
	// +optional
	Session string `json:"session,omitempty"`
	// Since is when the call was made.
	Since metav1.Time `json:"since"`
}

// InventoryResolution is an operator's word on what became of such a call, given with
// "ectobase-computelet journal resolve".
type InventoryResolution struct {
	// Entry is the number of the call in the journal.
	Entry int64 `json:"entry"`
	// Op is the name of the call.
	Op string `json:"op"`
	// Outcome is present if the call took effect, or absent if it did not.
	Outcome string `json:"outcome"`
	// Operator is who said so.
	Operator string `json:"operator"`
	// Reason that they gave.
	Reason string `json:"reason"`
	// At is when.
	At metav1.Time `json:"at"`
	// BootID is the kernel's ID of the boot in which they said so.
	// +optional
	BootID string `json:"bootID,omitempty"`
}
