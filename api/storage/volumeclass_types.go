// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// VolumeClassSpec describes the Volumes of a class.
type VolumeClassSpec struct {
	// Provisioner selects the volumeproviders that serve the class: those
	// configured with this provisioner.
	Provisioner string
	// Parameters are passed to the backend's CreateVolume.
	Parameters map[string]string
	// AllowExpansion lets the Volumes of the class grow.
	AllowExpansion bool
	// LiveMigration says the backend supports dual-hold and Promote, so a
	// live migration can hold a Volume of the class from two hosts at once.
	LiveMigration bool
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumeClass is an operator-defined kind of Volume.
type VolumeClass struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec VolumeClassSpec
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumeClassList is a list of VolumeClass objects.
type VolumeClassList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []VolumeClass
}
