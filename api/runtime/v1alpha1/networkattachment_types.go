// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// HostFencing says whether a grant needs a network provider that can cut off
// a lost host: its class's hostFencing.
type HostFencing string

const (
	// HostFencingRequired: a HostLost Fence is Enforced for the grant only once
	// its plugin cut the host off by its addresses. A CellLost Fence does not
	// wait for that: the operator confirmed the exclusion of the cell.
	HostFencingRequired HostFencing = "Required"
	// HostFencingNotRequired: such a Fence is Enforced though the host was not
	// cut off, which its enforcer entry then says.
	HostFencingNotRequired HostFencing = "NotRequired"
)

// NetworkAttachmentSpec is a grant of network access for one interface of one instance.
type NetworkAttachmentSpec struct {
	// ClassName selects the network provider.
	ClassName    string `json:"className"`
	InstanceName string `json:"instanceName"`
	// InstanceUID is the UID of the instance InstanceName names (on a cell
	// copy: of the central instance). Set on create, immutable with
	// InstanceName (cell-controllers spec §12).
	InstanceUID types.UID `json:"instanceUID"`
	Interface   string    `json:"interface"`
	// BackendRef is the user-owned provider object, copied verbatim from the Machine.
	// +optional
	BackendRef *TypedObjectReference `json:"backendRef,omitempty"`
	// Parameters is opaque provider input, copied verbatim from the Machine.
	// +optional
	Parameters *runtime.RawExtension `json:"parameters,omitempty"`
	// +optional
	CellRef *CellObjectReference `json:"cellRef,omitempty"`
	Epoch   int64                `json:"epoch"`
	Mode    GrantMode            `json:"mode"`
	// PluginRef is the NetworkPlugin that serves the grant, by name (the
	// plugin that realizes it on a host) and UID. It is pinned from the
	// interface's NetworkAttachmentClass at its first grant, and from its
	// previous grant at later epochs. Set once and immutable, as a volume
	// grant's storageProviderRef; a grant without one fits no host.
	// +optional
	PluginRef *NetworkPluginReference `json:"pluginRef,omitempty"`
	// Selectors are the class's CEL selectors, pinned with PluginRef: every
	// one must be true for the host's plugin. Immutable.
	// +optional
	// +listType=atomic
	Selectors []NetworkPluginSelector `json:"selectors,omitempty"`
	// DeviceKinds restrict the device kinds, pinned with PluginRef; empty
	// allows any kind the plugin and the host's MachineRuntime share.
	// Immutable.
	// +optional
	// +listType=set
	DeviceKinds []DeviceKind `json:"deviceKinds,omitempty"`
	// LiveMigration is the class's policy, pinned with PluginRef: the grant
	// migrates live only if this and the provider's status.liveMigration
	// are both true. Immutable.
	// +optional
	LiveMigration bool `json:"liveMigration,omitempty"`
	// HostFencing is the class's, pinned with PluginRef; empty means
	// Required. Immutable.
	// +optional
	HostFencing HostFencing `json:"hostFencing,omitempty"`
	// Delegation is the range of Machine epochs a cell may use after
	// this grant's own: set on every grant of an assignment, which no host
	// ever holds, and on no other. Immutable.
	// +optional
	Delegation *EpochDelegation `json:"delegation,omitempty"`
	// AssignmentRef is set on every grant of an execution, and on no other:
	// the assignment, and its grant this one derives from. Immutable.
	// +optional
	AssignmentRef *GrantAssignmentReference `json:"assignmentRef,omitempty"`
}

// RequiresHostFencing reports whether the grant needs a plugin that can cut
// off a lost host: any hostFencing but NotRequired.
func (s *NetworkAttachmentSpec) RequiresHostFencing() bool {
	return s.HostFencing != HostFencingNotRequired
}

// PluginName is the name of the plugin that serves the grant, "" when it
// pins none.
func (s *NetworkAttachmentSpec) PluginName() string {
	if s.PluginRef == nil {
		return ""
	}
	return s.PluginRef.Name
}

// MaxNetworkBindingSize bounds NetworkBinding.Data, in bytes.
const MaxNetworkBindingSize = runtimeapi.MaxNetworkBindingSize

// NetworkBinding is where a host plumbed a network grant: the computelet writes
// it on the cell copy once its machine is created, and the broker reflects
// it onto the central grant. The network provider commits the grant with it
// (the ERI NetworkRuntime.Commit's binding). Core never looks into Data: two
// bindings are the same when their bytes and epochs are.
type NetworkBinding struct {
	// Data is NetworkPlugin.Attach's binding, opaque to core and compared
	// byte by byte: at most MaxNetworkBindingSize bytes, empty when the
	// plugin answered none.
	// +optional
	Data []byte `json:"data,omitempty"`
	// Epoch is the epoch the grant was attached at: its spec.epoch.
	Epoch int64 `json:"epoch"`
}

// NetworkAttachmentStatus is written by the grant's network provider: its phase,
// topology and context, whether it can be held from two hosts at once, the
// epochs it committed and promoted the grant at, and Ready. Its binding is
// written by the computelet on the cell copy, and by the broker on the central
// grant.
type NetworkAttachmentStatus struct {
	// Phase is the grant's progress; empty means Pending.
	// +optional
	Phase GrantPhase `json:"phase,omitempty"`
	// AllowedTopology lists the cells, as label selectors over ComputeCell
	// labels, on which the provider can realize the grant. Any term may match;
	// empty once Constrained means any cell.
	// +optional
	// +listType=atomic
	AllowedTopology []metav1.LabelSelector `json:"allowedTopology,omitempty"`
	// Context is opaque provider data for its cell's node agents, written once the grant is Ready.
	// +optional
	Context []byte `json:"context,omitempty"`
	// LiveMigration says the provider can hold the grant from two hosts at
	// once (dual-hold), as a live migration needs.
	// +optional
	LiveMigration bool `json:"liveMigration,omitempty"`
	// PromotedEpoch is the epoch at which the provider promoted the grant
	// from a migration target to active.
	// +optional
	PromotedEpoch int64 `json:"promotedEpoch,omitempty"`
	// Binding is where the host plumbed the grant.
	// +optional
	Binding *NetworkBinding `json:"binding,omitempty"`
	// HostBinding is the host the cell committed the grant to, written by
	// the cell's broker on the central grant only. It is never removed, only
	// replaced by a higher revision, so that no revision is used twice.
	// +optional
	HostBinding *HostBinding `json:"hostBinding,omitempty"`
	// CommittedEpoch is the epoch at which the provider last committed the
	// grant with its binding.
	// +optional
	CommittedEpoch int64 `json:"committedEpoch,omitempty"`
	// CommittedBinding is the binding the provider last committed the grant
	// with, written with committedEpoch and Ready: Ready speaks of the grant's
	// current binding only while the two are the same.
	// +optional
	CommittedBinding *NetworkBinding `json:"committedBinding,omitempty"`
	// Conditions holds Ready: whether the provider prepared the grant, and
	// committed it once it was bound. Central adds ProviderAvailable=False
	// (NoProvider) while the grant is Pending and no networkprovider serves
	// its plugin.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkAttachment grants an instance's interface access to a network provider.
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
