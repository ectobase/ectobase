// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// CellConfigurationName is the name of a cell's one CellConfiguration.
const CellConfigurationName = "local"

// +genclient
// +genclient:nonNamespaced
// +genclient:noStatus
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// CellConfiguration is a cell's one configuration (cell-controllers spec
// §5.5): the cluster-scoped singleton "local", written only by a cell
// admin, read by the broker, the cell scheduler, the cell controller
// manager and (maxClockSkew, activationMargin) the computelets.
type CellConfiguration struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec CellConfigurationSpec
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// CellConfigurationList is a list of CellConfiguration objects.
type CellConfigurationList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []CellConfiguration
}

// CellConfigurationSpec is the cell's configuration.
type CellConfigurationSpec struct {
	// LostHostQuarantine is how long after it was declared Lost a host
	// binds nothing; it must exceed MaxClockSkew. No storage fence depends
	// on it: a backend excludes a fenced host until released on evidence.
	LostHostQuarantine metav1.Duration
	// HostGracePeriod is how long a host's Lease must stay expired before
	// the host is Lost; it must exceed MaxClockSkew.
	HostGracePeriod metav1.Duration
	// MaxClockSkew is the pairwise bound between the clocks of the cell's
	// processes (§6.6), at most a minute.
	MaxClockSkew metav1.Duration
	// ActivationMargin is the least remaining authority an activating
	// operation needs (§6.6).
	ActivationMargin metav1.Duration
}
