// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// NetworkAttachmentSpec says which interface of which instance it is for, and which
// provider serves it.
type NetworkAttachmentSpec struct {
	// ClassName is the NetworkAttachmentClass, which selected the provider.
	ClassName string `json:"className"`
	// InstanceName is the instance that has the grant. It never changes.
	InstanceName string `json:"instanceName"`
	// InstanceUID is the UID of that instance. In a cell, on the copy of an assignment's
	// grant, it is still the UID that the assignment has in central. It never changes.
	InstanceUID types.UID `json:"instanceUID"`
	// Interface is the name of the interface in the Machine.
	Interface string `json:"interface"`
	// BackendRef is the provider's own object that the Machine names, unchanged. It is in
	// central only.
	// +optional
	BackendRef *TypedObjectReference `json:"backendRef,omitempty"`
	// CellRef is the cell that the instance was placed on.
	// +optional
	CellRef *CellObjectReference `json:"cellRef,omitempty"`
	// Epoch is the epoch of the interface that the grant is for: the Machine's, or a higher one if
	// the interface was added while the Machine ran.
	Epoch int64 `json:"epoch"`
	// Mode is Active or MigrationTarget.
	Mode GrantMode `json:"mode"`
	// PluginRef is the NetworkPlugin that serves the grant. The first grant of an
	// interface takes it from the NetworkAttachmentClass, and each later one from the
	// grant before. It never changes. No host takes a grant without one.
	// +optional
	PluginRef *NetworkPluginReference `json:"pluginRef,omitempty"`
	// Selectors are the conditions of the NetworkAttachmentClass that the plugin on the
	// host has to meet, all of them. They are taken over together with pluginRef and never
	// change.
	// +optional
	// +listType=atomic
	Selectors []NetworkPluginSelector `json:"selectors,omitempty"`
	// DeviceKinds are the kinds of device that are allowed. Empty allows any that the
	// plugin and the host's machine runtime have in common. They are taken over together
	// with pluginRef and never change.
	// +optional
	// +listType=set
	DeviceKinds []DeviceKind `json:"deviceKinds,omitempty"`
	// LiveMigration is whether the NetworkAttachmentClass allows a live migration. The
	// provider has to support it too (status.liveMigration). It is taken over together
	// with pluginRef and never changes.
	// +optional
	LiveMigration bool `json:"liveMigration,omitempty"`
	// Delegation is, on a grant of an assignment, the range of the interface's epochs that
	// the cell may use. It is set on no other grant.
	// +optional
	Delegation *EpochDelegation `json:"delegation,omitempty"`
	// AssignmentRef is, on a grant of an execution, the assignment and the grant there
	// that this one comes from. It is set on no other grant and never changes.
	// +optional
	AssignmentRef *GrantAssignmentReference `json:"assignmentRef,omitempty"`
}

// PluginName is the name of the plugin that serves the grant, "" when it
// pins none.
func (s *NetworkAttachmentSpec) PluginName() string {
	if s.PluginRef == nil {
		return ""
	}
	return s.PluginRef.Name
}

// MaxNetworkBindingSize is how many bytes the data of a network binding has at most: 4096.
const MaxNetworkBindingSize = runtimeapi.MaxNetworkBindingSize

// NetworkBinding is where a host has attached an interface. Only the network provider
// understands it. For example, it tells the backend on which node and port the VM is.
type NetworkBinding struct {
	// Data is what the network plugin on the host answered, 4096 bytes at most. ectobase
	// does not look into it.
	// +optional
	Data []byte `json:"data,omitempty"`
	// Epoch is the spec.epoch of the grant at which it was attached.
	Epoch int64 `json:"epoch"`
}

// NetworkAttachmentStatus is how far the grant is. The network provider writes it, except
// for binding and hostBinding. Those are only on the grant of an execution, in the cell.
type NetworkAttachmentStatus struct {
	// Phase is Pending, Constrained or Ready. Empty means Pending.
	// +optional
	Phase GrantPhase `json:"phase,omitempty"`
	// AllowedTopology are the cells in which the provider can serve the grant, as
	// selectors over the labels of the ComputeCells. One of them has to match. Empty means
	// any cell, once the phase is Constrained.
	// +optional
	// +listType=atomic
	AllowedTopology []metav1.LabelSelector `json:"allowedTopology,omitempty"`
	// Context is what the network plugin on the host needs to attach the interface. Only
	// the provider understands it. It is written before the grant becomes Ready.
	// +optional
	Context []byte `json:"context,omitempty"`
	// LiveMigration: the provider can serve the interface on two hosts at once, as a live
	// migration needs it.
	// +optional
	LiveMigration bool `json:"liveMigration,omitempty"`
	// PromotedEpoch is the epoch at which the provider made this host the active one after
	// a live migration.
	// +optional
	PromotedEpoch int64 `json:"promotedEpoch,omitempty"`
	// Binding is where the host has attached the interface. Its computelet writes it once
	// the VM exists.
	// +optional
	Binding *NetworkBinding `json:"binding,omitempty"`
	// HostBinding is the host that the grant is bound to. The cell controller manager
	// writes it. It is only ever replaced by one with a higher revision.
	// +optional
	HostBinding *HostBinding `json:"hostBinding,omitempty"`
	// CommittedEpoch is the epoch at which the provider last told its backend the binding.
	// +optional
	CommittedEpoch int64 `json:"committedEpoch,omitempty"`
	// CommittedBinding is the binding that the provider last told its backend. The grant
	// is Ready for the present binding only if the two are the same.
	// +optional
	CommittedBinding *NetworkBinding `json:"committedBinding,omitempty"`
	// Conditions are Ready, Delegated on a grant of an assignment, and ProviderAvailable
	// while no provider serves the plugin.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkAttachment allows an instance to use one network interface. It is a grant: the
// network provider prepares the interface for the epoch in it, and the host attaches the
// VM by it.
//
// An assignment has one for each interface. It delegates epochs, and no host uses it. In
// the cell each execution gets its own.
type NetworkAttachment struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   NetworkAttachmentSpec   `json:"spec,omitempty"`
	Status NetworkAttachmentStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkAttachmentList is a list of NetworkAttachment objects.
type NetworkAttachmentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []NetworkAttachment `json:"items"`
}
