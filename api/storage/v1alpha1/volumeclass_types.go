// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// VolumeClassSpec describes the Volumes of a class.
type VolumeClassSpec struct {
	// Provisioner selects the volumeproviders that serve the class: those
	// configured with this provisioner.
	Provisioner string `json:"provisioner"`
	// Parameters are passed to the backend's CreateVolume.
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`
	// AllowExpansion lets the Volumes of the class grow.
	// +optional
	AllowExpansion bool `json:"allowExpansion,omitempty"`
	// LiveMigration says the backend supports dual-hold and Promote, so a
	// live migration can hold a Volume of the class from two hosts at once.
	// +optional
	LiveMigration bool `json:"liveMigration,omitempty"`
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumeClass is an operator-defined kind of Volume.
type VolumeClass struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec VolumeClassSpec `json:"spec,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// VolumeClassList is a list of VolumeClass objects.
type VolumeClassList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []VolumeClass `json:"items"`
}
