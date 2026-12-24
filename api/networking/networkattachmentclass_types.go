// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networking

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DeviceKind is a kind of network device: TAP, VHOST_USER, VF, VDPA or
// MACVTAP.
type DeviceKind string

// NetworkPluginSelector selects a host's network plugin.
type NetworkPluginSelector struct {
	// CEL is an expression over the variable plugin: plugin.name (string)
	// and plugin.attributes, a map from a qualified name to a typed
	// attribute with exactly one of string, int, bool or version (semver,
	// compared with the semver library) set. It must be of type bool and
	// within the cost limit; it is compiled on create and update. A runtime
	// error is no match. Reading an attribute the plugin does not have is
	// such an error, so an expression on an attribute a plugin may lack
	// guards it with in, for example
	// "k" in plugin.attributes && plugin.attributes["k"].string == "v".
	CEL *CELSelector
}

// CELSelector is a CEL expression that evaluates to bool.
type CELSelector struct {
	Expression string
}

// HostFencing says whether the interfaces of a class need a network
// provider that can cut them off from the network on a lost host.
type HostFencing string

const (
	// HostFencingRequired: only a plugin that declares subject-fencing or
	// generation-fencing (NetworkPlugin.status.capabilities) serves the class. A Machine's
	// interfaces are cut off from the network on the lost host before it runs
	// elsewhere; where they cannot be, automatic recovery waits for the operator.
	HostFencingRequired HostFencing = "Required"
	// HostFencingNotRequired: any plugin serves the class. Machines are
	// recovered though their interfaces were not cut off on the lost host (its plugin
	// does not declare that it can, or knows the host under another generation): a host
	// that still runs may use the same addresses as the Machine recovered elsewhere.
	HostFencingNotRequired HostFencing = "NotRequired"
)

// NetworkAttachmentClassSpec says which network plugin realizes the
// interfaces of the class, on which hosts, with which device kinds, and
// whether they may migrate live and need a provider that can cut them off on
// a lost host. A change of selectors, liveMigration, hostFencing or deviceKinds
// affects only grants created after it: a grant pins them.
type NetworkAttachmentClassSpec struct {
	// Plugin is the plugin name hosts advertise. Immutable.
	Plugin string
	// Selectors must all be true for a host's plugin.
	Selectors []NetworkPluginSelector
	// LiveMigration is the class's policy: its interfaces migrate live only
	// if it is true and their provider allows it too.
	LiveMigration bool
	// HostFencing is Required or NotRequired; empty means Required: no grant
	// of the class is created while its plugin does not declare
	// subject-fencing or generation-fencing.
	HostFencing HostFencing
	// DeviceKinds restrict the device kinds; empty allows any kind the
	// plugin and the host's MachineRuntime share.
	DeviceKinds []DeviceKind
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkAttachmentClass is an operator-defined kind of network
// attachment: a Machine interface's attachment.className names one.
type NetworkAttachmentClass struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec NetworkAttachmentClassSpec
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// NetworkAttachmentClassList is a list of NetworkAttachmentClass objects.
type NetworkAttachmentClassList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []NetworkAttachmentClass
}
