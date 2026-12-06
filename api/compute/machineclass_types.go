// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RecoveryPolicy is what the lifecycle controller does with a Machine of the
// class whose host or pool is lost.
type RecoveryPolicy string

const (
	// RecoveryPolicyFenceAndRecover fences the lost epoch, then advances the
	// Machine to the next one. An empty policy means this.
	RecoveryPolicyFenceAndRecover RecoveryPolicy = "FenceAndRecover"
	// RecoveryPolicyWait fences the lost epoch, then waits for an operator.
	RecoveryPolicyWait RecoveryPolicy = "Wait"
	// RecoveryPolicyManual does nothing about a lost host or pool until an
	// operator asks.
	RecoveryPolicyManual RecoveryPolicy = "Manual"
)

// MachineClassRecovery is how Machines of the class recover from a lost host
// or pool.
type MachineClassRecovery struct {
	// Policy is empty or one of FenceAndRecover, Wait and Manual; empty means
	// FenceAndRecover.
	Policy RecoveryPolicy
}

// MachineClassMigration is how Machines of the class may migrate.
type MachineClassMigration struct {
	// Modes are the modes allowed, Live and Offline; none means the class
	// never migrates.
	Modes []MigrationMode
}

// MachineClassSpec describes the resources a Machine of this class gets.
type MachineClassSpec struct {
	// Resources are the resources (cpu, memory) a Machine of this class gets.
	Resources corev1.ResourceList
	// Recovery is copied into each instance with the resources, and fixed
	// for that instance. Nil means FenceAndRecover.
	Recovery *MachineClassRecovery
	// Migration is copied into each instance with the resources. Nil allows
	// Live and Offline.
	Migration *MachineClassMigration
}

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineClass is an operator-defined size of Machine.
type MachineClass struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec MachineClassSpec
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MachineClassList is a list of MachineClass objects.
type MachineClassList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []MachineClass
}
