// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// The objects of the delegated Machine t/web in its cell: the copy of its
// assignment web.e1 and of that one's grants, its first execution web.e2 with
// its own grants, and that one's Fence.

func assignment() *runtimeapi.MachineInstance {
	i := instance()
	i.Spec.Role, i.Spec.Delegation = runtimeapi.RoleAssignment, &runtimeapi.EpochDelegation{UpToEpoch: 1 + runtimeapi.DelegatedEpochs}
	i.Finalizers = []string{runtimeapi.FinalizerDelegation}
	i.Status.Delegation = &runtimeapi.InstanceDelegationStatus{Phase: runtimeapi.DelegationPhaseActive}
	i.Status.Execution = &runtimeapi.InstanceExecution{Epoch: 2, Subjects: &runtimeapi.DelegatedSubjects{
		Volumes: []runtimeapi.FenceVolume{{VolumeUID: "v1", UpToEpoch: 4, Pool: "ssd"}},
		Plugins: []runtimeapi.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0"}}}}}
	return i
}

func execution() *runtimeapi.MachineInstance {
	i := instance()
	i.Name, i.UID, i.Spec.Epoch = "web.e2", "x2", 2
	i.Labels = map[string]string{runtimev1alpha1.LabelMachine: "web"}
	i.Spec.Role, i.Spec.AssignmentRef = runtimeapi.RoleExecution, &runtimeapi.AssignmentReference{Name: "web.e1", UID: "c1"}
	return i
}

func executionOwner() []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
		Name: "web.e2", UID: "x2", Controller: ptr.To(true)}}
}

func volBase() *runtimeapi.VolumeAttachment {
	g := volGrant("")
	g.Name = "web.e1.disk"
	g.Labels[storagev1alpha1.LabelVolumePool] = "ssd"
	g.Spec.Epoch, g.Spec.Delegation = 3, &runtimeapi.EpochDelegation{UpToEpoch: 3 + runtimeapi.DelegatedEpochs}
	g.Spec.StorageProviderRef = &runtimeapi.StorageProviderReference{Name: "ssd", UID: "p1"}
	return g
}

func netBase() *runtimeapi.NetworkAttachment {
	g := netGrant("")
	g.Name = "web.e1.eth0"
	g.Labels[runtimev1alpha1.LabelProvider] = "evpn"
	g.Spec.Delegation = &runtimeapi.EpochDelegation{UpToEpoch: 1 + runtimeapi.DelegatedEpochs}
	g.Spec.PluginRef = &runtimeapi.NetworkPluginReference{Name: "evpn", UID: "n1"}
	return g
}

func volExecution() *runtimeapi.VolumeAttachment {
	g := volBase()
	g.Name, g.UID, g.Labels = "web.e2.disk", "g3", map[string]string{storagev1alpha1.LabelVolumePool: "ssd"}
	g.OwnerReferences = executionOwner()
	g.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider, runtimeapi.FinalizerDelegation}
	g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Epoch = "web.e2", "x2", 4
	g.Spec.Delegation, g.Spec.AssignmentRef = nil, &runtimeapi.GrantAssignmentReference{Name: "web.e1", UID: "c1", GrantUID: "c3"}
	return g
}

func netExecution() *runtimeapi.NetworkAttachment {
	g := netBase()
	g.Name, g.UID, g.Labels = "web.e2.eth0", "g4", map[string]string{runtimev1alpha1.LabelProvider: "evpn"}
	g.OwnerReferences = executionOwner()
	g.Finalizers = []string{runtimev1alpha1.FinalizerNetworkProvider, runtimeapi.FinalizerDelegation}
	g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Epoch = "web.e2", "x2", 2
	g.Spec.Delegation, g.Spec.AssignmentRef = nil, &runtimeapi.GrantAssignmentReference{Name: "web.e1", UID: "c1", GrantUID: "c2"}
	return g
}

func cellFence() *runtimeapi.Fence {
	return &runtimeapi.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e2", UID: "f2", ResourceVersion: "10"},
		Spec: runtimeapi.FenceSpec{MachineRef: runtimeapi.MachineReference{Name: "web", UID: "m1"}, Epoch: 2,
			Reason: runtimeapi.FenceReasonMigration, AssignmentRef: &runtimeapi.AssignmentReference{Name: "web.e1", UID: "c1"},
			Network: &runtimeapi.FenceNetwork{MachineUID: "m1", UpToEpoch: 2, Interfaces: []string{"eth0"},
				Plugins: []runtimeapi.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0"}}}},
			Volumes:   []runtimeapi.FenceVolume{{VolumeUID: "v1", UpToEpoch: 4, Pool: "ssd"}},
			Enforcers: []string{"evpn", "volumepool/ssd"}},
	}
}

func deleting[T metav1.Object](m T) { m.SetDeletionTimestamp(new(metav1.Unix(1, 0))) }

func without[T metav1.Object](finalizer string) func(T) {
	return func(m T) {
		var out []string
		for _, f := range m.GetFinalizers() {
			if f != finalizer {
				out = append(out, f)
			}
		}
		m.SetFinalizers(out)
	}
}
