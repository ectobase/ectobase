// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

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
	Resources corev1.ResourceList
	// Drain, set by an operator, places nothing new on the host and moves away what runs
	// there.
	Drain bool
}

// HostStatus is written by the host's computelet, and for the conditions Lost and Drained
// by the cell controller manager.
type HostStatus struct {
	// HostGeneration names the present stretch of the host's work. The host takes a new
	// one when it boots, and when the present one was ended and it has let go of
	// everything. What is bound to the host is bound under one generation, and never
	// starts under another.
	HostGeneration *HostGeneration
	// EndedHostGeneration is a generation that is over, although the host may still have
	// worked under it. If it is the present one, nothing starts on the host until it takes
	// a new one. It does not say that the host is cut off.
	EndedHostGeneration string
	// ReturnedFrom says which loss the host has returned from: the value of
	// runtime.ectobase.dev/lost on its Lease. The host writes it once it works again. If
	// its generation was ended, it first lets go of everything. The cell controller
	// manager then takes back Lost.
	ReturnedFrom string
	// Addresses are the storage addresses of the host, as plain IP addresses: those that
	// its computelet is configured with, or else all of its global ones. If the host is
	// lost, the storage backends cut it off by them.
	Addresses []string
	// ConsoleAddress is where the computelet serves the consoles of the host's VMs to the
	// cell's API server, as IP:PORT. Empty: consoles are not switched on at this host.
	ConsoleAddress string
	// NetworkPlugins are the network plugins that the host has. If two report the same
	// name, neither is listed.
	NetworkPlugins []NetworkPlugin
	// VolumePlugins are the volume plugins that the host has. If two report the same name,
	// neither is listed. The host serves a volume driver if exactly one ready plugin
	// supports it.
	VolumePlugins []VolumePlugin
	// Inventory is the list of what the host's machine runtime and plugins really have,
	// compared with what they should have.
	Inventory *HostInventory
	// TrustNumber is the number of the set of CAs by which the host checks another host in
	// a live migration. 0 means none. A host that can migrate live and is behind its cell
	// (status.trustConfirmed of the CellIdentity) is not Ready.
	TrustNumber int64
	Conditions  []metav1.Condition
}

// HostGeneration is one stretch of a host's work.
type HostGeneration struct {
	// Name is random and used only once.
	Name string
	// BootID is the kernel's ID of the boot that it belongs to.
	BootID string
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Host is one host of a cell. Its computelet registers it. The labels say where it is, and
// a Machine's constraints can go by them.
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

// NetworkPlugin is a network plugin on a host, as the computelet found it.
type NetworkPlugin struct {
	// Name of the plugin, as it reports it.
	Name string
	// Attributes of the plugin. A NetworkAttachmentClass can select by them.
	Attributes map[string]NetworkPluginAttribute
	// DeviceKinds are the kinds of device that the plugin makes and that the host's
	// machine runtime can give to a VM.
	DeviceKinds []DeviceKind
	// Capacity is how many interfaces the plugin takes on this host. 0 means none, unless
	// unlimited is set.
	Capacity int64
	// Unlimited: the plugin takes any number of interfaces. Capacity is not set then.
	Unlimited bool
	// Ready: the plugin passes its check. One that fails it a few times in a row
	// (--probe-failure-threshold of the computelet) is not ready until it passes again.
	// Its entry stays, and nothing new is placed with it.
	Ready bool
}

// VolumePlugin is a volume plugin on a host, as the computelet found it.
type VolumePlugin struct {
	// Name of the plugin, as it reports it.
	Name string
	// Drivers are the volume drivers that the plugin supports.
	Drivers []string
	// AmbiguousDrivers are those drivers that another plugin of the host supports too. No
	// volume is attached with them. What is already attached stays with the plugin that
	// did it.
	AmbiguousDrivers []string
	// Ready: the plugin passes its check, as in networkPlugins. While it does not, its
	// entry stays.
	Ready bool
	// InstanceID names the running process of the plugin. It changes when the plugin
	// restarts, which affects no volume.
	InstanceID string
}

// HostInventory is what a computelet found on its host: the VMs that the machine runtime
// has, and how many of them the host's allocation record explains.
type HostInventory struct {
	// HostUID is the UID of the Host that it was taken for.
	HostUID types.UID
	// SessionUID names the run of the computelet that took it.
	SessionUID string
	// Sequence rises with every report of that run.
	Sequence   int64
	ObservedAt metav1.Time
	// Journal is the operation journal that the computelet uses.
	Journal *InventoryJournal
	// AllocationNonce repeats quarantine.inventoryNonce of the host's allocation record.
	// So it is clear that the inventory was taken after the quarantine began.
	AllocationNonce string
	// Machines is how many VMs the machine runtime has.
	Machines  int32
	Explained int32
	// ForeignMachines are the others, 64 at most.
	ForeignMachines []ForeignMachine
	// ForeignAttachments are open attachments the host cannot account for.
	// An explained VM accounts for its attachments. A bound copy's slot and
	// held grant account for its NIC even before the VM exists.
	ForeignAttachments []ForeignAttachment
	// UnresolvedOperations are calls to the runtime or a plugin of which nobody knows
	// whether they took effect.
	UnresolvedOperations []UnresolvedOperation
	// Resolutions are the last 16 of such calls that an operator has resolved.
	Resolutions []InventoryResolution
}

// InventoryJournal names an operation journal: the file in which a host notes each call to
// its runtime before it makes it.
type InventoryJournal struct {
	JournalID  string
	Generation int64
}

// ForeignMachine is a VM on the host that ectobase cannot explain. It is left as it is.
type ForeignMachine struct {
	ID     string
	Name   string
	CPU    *resource.Quantity
	Memory *resource.Quantity
	// Reason why it is foreign:
	//
	//   - NoCopy: no instance of this host belongs to it.
	//   - OtherIncarnation: its instance, or the allocation record, belongs to an earlier
	//     Host of the same name.
	//   - NoEntry: its instance has no entry in the allocation record.
	//   - Mismatch: its instance or entry names another Machine or epoch.
	Reason string
}

// ForeignAttachment is a volume or interface the host cannot account for.
type ForeignAttachment struct {
	// Kind is Network or Volume.
	Kind    string
	Plugin  string
	Target  string
	Session string
}

// UnresolvedOperation is a call of which nobody knows whether it took effect, for example
// because the host stopped before the answer came.
type UnresolvedOperation struct {
	Entry  int64
	Op     string
	Target string
	// MachineUID is the UID of the Machine that the call was about. It is empty if the
	// host has no instance of it any more.
	MachineUID types.UID
	Epoch      int64
	Attachment string
	Session    string
	Since      metav1.Time
}

// InventoryResolution is an operator's word on what became of such a call, given with
// "ectobase-computelet journal resolve".
type InventoryResolution struct {
	Entry int64
	Op    string
	// Outcome is present if the call took effect, or absent if it did not.
	Outcome  string
	Operator string
	Reason   string
	At       metav1.Time
	BootID   string
}
