// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
)

// NetworkAttachmentSpec is a grant of network access for one interface of one instance.
type NetworkAttachmentSpec struct {
	// ClassName selects the network provider.
	ClassName    string
	InstanceName string
	Interface    string
	// BackendRef is the user-owned provider object, copied verbatim from the Machine.
	BackendRef *TypedObjectReference
	// Parameters is opaque provider input, copied verbatim from the Machine.
	Parameters *kruntime.RawExtension
	PoolRef    *LocalObjectReference
	Epoch      int64
	Mode       GrantMode
}

// NetworkAttachmentStatus is filled by the network provider in later slices.
type NetworkAttachmentStatus struct{}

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
