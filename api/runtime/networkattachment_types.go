// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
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
	ClassName    string
	InstanceName string
	// InstanceUID is the UID of the instance InstanceName names (on a cell
	// copy: of the central instance). Set on create, immutable with
	// InstanceName: the grant's scope follows its instance by this identity,
	// never by its mutable ownerReference (cell-controllers spec §12).
	InstanceUID types.UID
	Interface   string
	// BackendRef is the user-owned provider object, copied verbatim from the Machine.
	BackendRef *TypedObjectReference
	// Parameters is opaque provider input, copied verbatim from the Machine.
	Parameters *kruntime.RawExtension
	CellRef    *CellObjectReference
	Epoch      int64
	Mode       GrantMode
	// PluginRef is the NetworkPlugin that serves the grant, by name (the
	// plugin that realizes it on a host) and UID. It is pinned from the
	// interface's NetworkAttachmentClass at its first grant, and from its
	// previous grant at later epochs. Set once and immutable, as a volume
	// grant's storageProviderRef; a grant without one fits no host.
	PluginRef *NetworkPluginReference
	// Selectors are the class's CEL selectors, pinned with PluginRef: every
	// one must be true for the host's plugin. Immutable.
	Selectors []NetworkPluginSelector
	// DeviceKinds restrict the device kinds, pinned with PluginRef; empty
	// allows any kind the plugin and the host's MachineRuntime share.
	// Immutable.
	DeviceKinds []DeviceKind
	// LiveMigration is the class's policy, pinned with PluginRef: the grant
	// migrates live only if this and the provider's status.liveMigration
	// are both true. Immutable.
	LiveMigration bool
	// HostFencing is the class's, pinned with PluginRef; empty means
	// Required. Immutable.
	HostFencing HostFencing
	// Delegation is the range of Machine epochs a cell may use after
	// this grant's own: set on every grant of an assignment, which no host
	// ever holds, and on no other. Immutable.
	Delegation *EpochDelegation
	// AssignmentRef is set on every grant of an execution, and on no other:
	// the assignment, and its grant this one derives from. Immutable.
	AssignmentRef *GrantAssignmentReference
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
const MaxNetworkBindingSize = 4096

// NetworkBinding is where a host plumbed a network grant: the computelet writes
// it on the cell copy once its machine is created, and the broker reflects
// it onto the central grant. The network provider commits the grant with it
// (the ERI NetworkRuntime.Commit's binding). Core never looks into Data: two
// bindings are the same when their bytes and epochs are.
type NetworkBinding struct {
	// Data is NetworkPlugin.Attach's binding, opaque to core and compared
	// byte by byte: at most MaxNetworkBindingSize bytes, empty when the
	// plugin answered none.
	Data []byte
	// Epoch is the epoch the grant was attached at: its spec.epoch.
	Epoch int64
}

// NetworkAttachmentStatus is written by the grant's network provider: its phase,
// topology and context, whether it can be held from two hosts at once, the
// epochs it committed and promoted the grant at, and Ready. Its binding is
// written by the computelet on the cell copy, and by the broker on the central
// grant.
type NetworkAttachmentStatus struct {
	// Phase is the grant's progress; empty means Pending.
	Phase GrantPhase
	// AllowedTopology lists the cells, as label selectors over ComputeCell
	// labels, on which the provider can realize the grant. Any term may match;
	// empty once Constrained means any cell.
	AllowedTopology []metav1.LabelSelector
	// Context is opaque provider data for its cell's node agents, written once the grant is Ready.
	Context []byte
	// LiveMigration says the provider can hold the grant from two hosts at
	// once (dual-hold), as a live migration needs.
	LiveMigration bool
	// PromotedEpoch is the epoch at which the provider promoted the grant
	// from a migration target to active.
	PromotedEpoch int64
	// Binding is where the host plumbed the grant.
	Binding *NetworkBinding
	// HostBinding is the host the cell committed the grant to, written by
	// the cell's broker on the central grant only. It is never removed, only
	// replaced by a higher revision, so that no revision is used twice.
	HostBinding *HostBinding
	// CommittedEpoch is the epoch at which the provider last committed the
	// grant with its binding.
	CommittedEpoch int64
	// CommittedBinding is the binding the provider last committed the grant
	// with, written with committedEpoch and Ready: Ready speaks of the grant's
	// current binding only while the two are the same.
	CommittedBinding *NetworkBinding
	// Conditions holds Ready: whether the provider prepared the grant, and
	// committed it once it was bound. Central adds ProviderAvailable=False
	// (NoProvider) while the grant is Pending and no networkprovider serves
	// its plugin.
	Conditions []metav1.Condition
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkAttachment grants an instance's interface access to a network provider.
type NetworkAttachment struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   NetworkAttachmentSpec
	Status NetworkAttachmentStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkAttachmentList is a list of NetworkAttachment objects.
type NetworkAttachmentList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []NetworkAttachment
}
