// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MachineClassRecovery is how Machines of the class recover from a lost host
// or cell.
type MachineClassRecovery struct {
	// Delegated asks that a Machine's cell recover and move it among its
	// hosts by itself, with or without central. Every persistent volume and
	// every network of the Machine must support delegation, and at least one
	// volume be persistent; otherwise the Machine does not start and says
	// why (DelegationReady). Inside its cell such a Machine migrates like any
	// other, between cells only offline.
	Delegated bool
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
	// Recovery is how Machines of the class recover. Nil means that central
	// recovers them.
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
