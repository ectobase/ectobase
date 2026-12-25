// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RecoveryPolicy is what the lifecycle controller does with a Machine of the
// class whose host or cell is lost.
type RecoveryPolicy string

const (
	// RecoveryPolicyFenceAndRecover fences the lost epoch, then advances the
	// Machine to the next one. An empty policy means this.
	RecoveryPolicyFenceAndRecover RecoveryPolicy = "FenceAndRecover"
	// RecoveryPolicyWait fences the lost epoch, then waits for an operator.
	RecoveryPolicyWait RecoveryPolicy = "Wait"
	// RecoveryPolicyManual does nothing about a lost host or cell until an
	// operator asks.
	RecoveryPolicyManual RecoveryPolicy = "Manual"
)

// MachineClassRecovery is how Machines of the class recover from a lost host
// or cell.
type MachineClassRecovery struct {
	// Policy is empty or one of FenceAndRecover, Wait and Manual; empty means
	// FenceAndRecover.
	// +optional
	Policy RecoveryPolicy `json:"policy,omitempty"`
	// Delegated asks that a Machine's cell recover and move it among its
	// hosts by itself, with or without central. Every persistent volume and
	// every network of the Machine must support delegation, and at least one
	// volume be persistent; otherwise the Machine does not start and says
	// why (DelegationReady). Inside its cell such a Machine migrates like any
	// other, between cells only offline.
	// +optional
	Delegated bool `json:"delegated,omitempty"`
}

// MachineClassMigration is how Machines of the class may migrate.
type MachineClassMigration struct {
	// Modes are the modes allowed, Live and Offline; none means the class
	// never migrates.
	// +optional
	// +listType=set
	Modes []MigrationMode `json:"modes,omitempty"`
}

// MachineClassSpec describes the resources a Machine of this class gets.
type MachineClassSpec struct {
	// Resources are the resources (cpu, memory) a Machine of this class gets.
	Resources corev1.ResourceList `json:"resources"`
	// Recovery is copied into each instance with the resources, and fixed
	// for that instance. Nil means FenceAndRecover.
	// +optional
	Recovery *MachineClassRecovery `json:"recovery,omitempty"`
	// Migration is copied into each instance with the resources. Nil allows
	// Live and Offline.
	// +optional
	Migration *MachineClassMigration `json:"migration,omitempty"`
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineClass is an operator-defined size of Machine.
type MachineClass struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec MachineClassSpec `json:"spec,omitempty"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineClassList is a list of MachineClass objects.
type MachineClassList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []MachineClass `json:"items"`
}
