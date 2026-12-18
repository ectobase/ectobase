// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MachineInstanceSpec is the realization of one Machine at one epoch.
type MachineInstanceSpec struct {
	MachineRef MachineReference `json:"machineRef"`
	Epoch      int64            `json:"epoch"`
	Role       Role             `json:"role"`
	// Power is the desired power state, copied from the Machine.
	// +optional
	Power Power `json:"power,omitempty"`
	// Class is the machine class resolved when the instance was expanded.
	Class InstanceClass `json:"class"`
	// PoolSelector restricts the pools the instance may be placed on.
	// +optional
	PoolSelector *metav1.LabelSelector `json:"poolSelector,omitempty"`
	// PoolRef is the pool the scheduler placed the instance on.
	// +optional
	PoolRef *LocalObjectReference `json:"poolRef,omitempty"`
	// PreviousPoolRef is the pool the previous epoch's instance was placed
	// on, set by the instance controller when it expands the next epoch. The
	// scheduler prefers it among the pools that fit.
	// +optional
	PreviousPoolRef *LocalObjectReference `json:"previousPoolRef,omitempty"`
	// HostRef is the host the host scheduler bound the instance to. It is
	// set only on a pool-cluster copy.
	// +optional
	HostRef *LocalObjectReference `json:"hostRef,omitempty"`
	// Migration, on a live migration's source, carries the target's endpoint.
	// +optional
	Migration *InstanceMigration `json:"migration,omitempty"`
	// MigrationGroup, on a live migration's target, is the source host's
	// migration group: the host scheduler binds the target only to a host of
	// the same group.
	// +optional
	MigrationGroup string `json:"migrationGroup,omitempty"`
	// TargetHostRef is the host a migration's hint asks the instance to be
	// bound to.
	// +optional
	TargetHostRef *LocalObjectReference `json:"targetHostRef,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=name
	Interfaces []InstanceInterface `json:"interfaces,omitempty"`
	// Volumes are the machine's disks, in the Machine's order. The first entry
	// is the boot volume.
	// +optional
	// +listType=map
	// +listMapKey=name
	Volumes []InstanceVolume `json:"volumes,omitempty"`
}

// InstanceInterface links an interface to its NetworkAttachment.
type InstanceInterface struct {
	Name           string `json:"name"`
	AttachmentName string `json:"attachmentName"`
}

// InstanceVolume links a volume to its VolumeAttachment, or describes host-local scratch.
type InstanceVolume struct {
	Name string `json:"name"`
	// +optional
	AttachmentName string `json:"attachmentName,omitempty"`
	// +optional
	EmptyDisk *EmptyDiskSource `json:"emptyDisk,omitempty"`
}

// MachineInstanceStatus reports the instance's progress.
type MachineInstanceStatus struct {
	// Host is the host the instance runs on, written by its computelet.
	// +optional
	Host string `json:"host,omitempty"`
	// State is the observed machine state, written by its computelet.
	// +optional
	State InstanceState `json:"state,omitempty"`
	// Migration is the migration its computelet reports: on a target, its
	// endpoint; on a source, the phase of its migration to targetEndpoint.
	// +optional
	Migration *InstanceMigrationStatus `json:"migration,omitempty"`
	// HostCapabilities, HostMigrationGroup and HostDraining are, on a central
	// instance, the broker's reflection of the host the copy is bound to.
	// The lifecycle controller reads the capabilities and the group to decide
	// whether the instance can migrate live, and the group becomes a live
	// target's migrationGroup.
	// +optional
	// +listType=set
	HostCapabilities []string `json:"hostCapabilities,omitempty"`
	// +optional
	HostMigrationGroup string `json:"hostMigrationGroup,omitempty"`
	// HostDraining is informational: it shows central that the host drains.
	// No controller acts on it; a drain reaches the lifecycle controller as
	// the MigrationRequested condition the hostwatch sets on the copy.
	// +optional
	HostDraining bool `json:"hostDraining,omitempty"`
	// HostAddresses is, on a central instance, the broker's reflection of
	// the bound host's storage-network addresses (Host status.addresses).
	// A Host that is gone keeps its last reflection, as a lost host must
	// stay fenceable. The lifecycle controller copies it into a HostLost or
	// PoolLost Fence of the instance's epoch (spec.hostAddresses).
	// +optional
	// +listType=atomic
	HostAddresses []string `json:"hostAddresses,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineInstance is the realization of one Machine at one epoch on one pool.
type MachineInstance struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MachineInstanceSpec   `json:"spec,omitempty"`
	Status MachineInstanceStatus `json:"status,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineInstanceList is a list of MachineInstance objects.
type MachineInstanceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []MachineInstance `json:"items"`
}

// InstanceMigration is the migration the lifecycle controller asks of a
// live migration's source.
type InstanceMigration struct {
	// TargetEndpoint is the target's endpoint the source migrates to.
	// +optional
	TargetEndpoint string `json:"targetEndpoint,omitempty"`
	// Withdrawn takes targetEndpoint back (a rollback): the source must not
	// start a migration to it, cancels one that runs, and reports an answer
	// for it in status.migration: the migration's phase, or, when its machine
	// has none to it, Cancelled with the message NotStartedMessage.
	// +optional
	Withdrawn bool `json:"withdrawn,omitempty"`
}

// InstanceMigrationStatus is a migration as an instance's computelet reports it.
type InstanceMigrationStatus struct {
	// Endpoint is, on a target, the endpoint PrepareMigration returned.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`
	// TargetEndpoint is, on a source, the endpoint its machine migrates to.
	// +optional
	TargetEndpoint string `json:"targetEndpoint,omitempty"`
	// +optional
	Phase InstanceMigrationPhase `json:"phase,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
}
