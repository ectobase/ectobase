// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// CellConfigurationName is the name of a cell's one CellConfiguration.
const CellConfigurationName = runtimeapi.CellConfigurationName

// +genclient
// +genclient:nonNamespaced
// +genclient:noStatus
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// CellConfiguration is a cell's one configuration (cell-controllers spec
// §5.5): the cluster-scoped singleton "local", written only by a cell
// admin (the installer creates it), read by the broker, the cell
// scheduler, the cell controller manager and (maxClockSkew,
// activationMargin) the computelets. No process defaults it: a process
// that finds none does not reconcile. Only a cell serves it.
type CellConfiguration struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec CellConfigurationSpec `json:"spec"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// CellConfigurationList is a list of CellConfiguration objects.
type CellConfigurationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []CellConfiguration `json:"items"`
}

// CellConfigurationSpec is the cell's configuration.
type CellConfigurationSpec struct {
	// LostHostQuarantine is how long after it was declared Lost a host
	// binds nothing; it must exceed MaxClockSkew. No storage fence depends
	// on it: a backend excludes a fenced host until released on evidence.
	LostHostQuarantine metav1.Duration `json:"lostHostQuarantine"`
	// HostGracePeriod is how long a host's Lease must stay expired before
	// the host is Lost; it must exceed MaxClockSkew.
	HostGracePeriod metav1.Duration `json:"hostGracePeriod"`
	// MaxClockSkew is the pairwise bound between the clocks of the cell's
	// processes, at most a minute.
	MaxClockSkew metav1.Duration `json:"maxClockSkew"`
	// ActivationMargin is the least remaining authority an activating
	// operation needs.
	ActivationMargin metav1.Duration `json:"activationMargin"`
}
