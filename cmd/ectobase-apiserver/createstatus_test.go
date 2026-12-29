// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The cell's kinds are in test/cell.
var _ = Describe("a status that is sent with a create", func() {
	ctx := context.Background()

	var ns *corev1.Namespace
	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "createstatus-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
	})

	said := []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Saved", LastTransitionTime: metav1.Now()}}

	It("is dropped, for every kind", func() {
		meta := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Namespace: ns.Name, Name: name} }
		named := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Name: ns.Name + "-" + name} }
		inst := createInstance(ctx, ns.Name, "web.e1", nil, runtimev1alpha1.FenceVolume{VolumeUID: "v-root", Pool: "ceph-a", UpToEpoch: testenv.DelegatedRange(1).UpToEpoch})
		pool := &storagev1alpha1.VolumePool{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "ceph-a"}, pool)).To(Succeed())

		kinds := map[string]client.Object{
			"Machine": &computev1alpha1.Machine{ObjectMeta: meta("web"),
				Spec: computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
					Volumes: []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: computev1alpha1.LocalObjectReference{Name: "root"}}}},
				Status: computev1alpha1.MachineStatus{Epoch: 7, DelegatedUpToEpoch: 1 << 40, Conditions: said,
					Migration: &computev1alpha1.MachineMigrationStatus{LastAttemptEpoch: 6}, Reschedule: &computev1alpha1.MachineReschedule{Value: "a"}}},
			"ComputeCell": &computev1alpha1.ComputeCell{ObjectMeta: named("cell"),
				Status: computev1alpha1.ComputeCellStatus{Conditions: said,
					Registration: &computev1alpha1.CellRegistration{CellIdentityUID: "i1", RegisteredAt: metav1.Now()}}},
			"Volume": &storagev1alpha1.Volume{ObjectMeta: meta("data"),
				Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("10Gi")},
				Status: storagev1alpha1.VolumeStatus{AttachmentEpoch: 7, Handle: "h", Phase: storagev1alpha1.VolumePhaseAvailable, Conditions: said,
					VolumePoolRef: &storagev1alpha1.LocalObjectReference{Name: "ceph-a"}, Holder: &storagev1alpha1.VolumeHolder{Name: "web", UID: "web-uid"}}},
			"VolumePool": &storagev1alpha1.VolumePool{ObjectMeta: named("pool"), Spec: storagev1alpha1.VolumePoolSpec{IdentityRef: providerRef},
				Status: storagev1alpha1.VolumePoolStatus{Capabilities: []string{"oci-disk"}, Conditions: said}},
			"NetworkPlugin": &networkingv1alpha1.NetworkPlugin{ObjectMeta: named("plugin"),
				Spec:   networkingv1alpha1.NetworkPluginSpec{IdentityRef: networkingv1alpha1.ProviderIdentityReference{Name: providerRef.Name, UID: providerRef.UID}},
				Status: networkingv1alpha1.NetworkPluginStatus{Conditions: said}},
			"MachineInstance": &runtimev1alpha1.MachineInstance{ObjectMeta: meta("db.e1"),
				Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "db"}, Epoch: 1, Role: runtimev1alpha1.RoleAssignment,
					Delegation: testenv.DelegatedRange(1), Class: runtimev1alpha1.InstanceClass{Name: "small"}},
				Status: runtimev1alpha1.MachineInstanceStatus{Host: "host-1", State: runtimev1alpha1.InstanceStateRunning, Conditions: said,
					Delegation: &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive}}},
			"NetworkAttachment": &runtimev1alpha1.NetworkAttachment{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.eth0", Labels: map[string]string{runtimev1alpha1.LabelProvider: "evpn"}},
				Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: inst.Name, InstanceUID: inst.UID, Interface: "eth0", Epoch: 1,
					Mode: runtimev1alpha1.GrantModeActive, Delegation: inst.Spec.Delegation},
				Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Conditions: said}},
			"VolumeAttachment": &runtimev1alpha1.VolumeAttachment{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.root",
					Labels: map[string]string{storagev1alpha1.LabelVolumeUID: "v-root", storagev1alpha1.LabelVolumePool: "ceph-a"}},
				Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "root"}, InstanceName: inst.Name, InstanceUID: inst.UID,
					Volume: "root", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive, Delegation: inst.Spec.Delegation},
				Status: runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Conditions: said}},
			"Fence": &runtimev1alpha1.Fence{ObjectMeta: meta(runtimev1alpha1.FenceName(runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}, 1)),
				Spec: runtimev1alpha1.FenceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}, Epoch: 1, Reason: runtimev1alpha1.FenceReasonHostLost,
					Network:   &runtimev1alpha1.FenceNetwork{MachineUID: "m-uid", Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: 1}}}}},
					Enforcers: []string{"evpn"}},
				Status: runtimev1alpha1.FenceStatus{Enforcers: []runtimev1alpha1.FenceEnforcerStatus{{Name: "evpn", Phase: runtimev1alpha1.FenceEnforcerEnforced, ObservedGeneration: 1}},
					Conditions: []metav1.Condition{{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue, Reason: "Saved", LastTransitionTime: metav1.Now()}}}},
			"HostProviderStatus": &runtimev1alpha1.HostProviderStatus{
				ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", ns.UID, runtimev1alpha1.ProviderVolumePool, pool.UID)},
				Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: runtimev1alpha1.HostReference{Name: "host-1", UID: ns.UID, Generation: "x"},
					ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: pool.Name, UID: pool.UID}},
				Status: runtimev1alpha1.HostProviderStatusStatus{ObservedHostUID: ns.UID, ExclusionGuarantee: runtimev1alpha1.ExclusionProvided, Conditions: said}},
		}
		served := testenv.KindsWithStatus(admin, computev1alpha1.SchemeGroupVersion, storagev1alpha1.SchemeGroupVersion,
			networkingv1alpha1.SchemeGroupVersion, runtimev1alpha1.SchemeGroupVersion)
		for _, kind := range served {
			Expect(kinds).To(HaveKey(kind), "the table lacks a kind")
		}
		Expect(served).To(HaveLen(len(kinds)))
		for _, obj := range kinds {
			if obj.GetNamespace() == "" {
				DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, obj))).To(Succeed()) })
			}
			testenv.ExpectCreatedWithoutStatus(ctx, k8sClient, obj, nil)
		}
	})

	It("is dropped with a create by server-side apply, while a Machine's reschedule annotation is still used up", func() {
		m := computeac.Machine("web", ns.Name).WithAnnotations(map[string]string{computev1alpha1.AnnotationReschedule: "a"}).
			WithSpec(computeac.MachineSpec().WithMachineClassRef(computeac.LocalObjectReference().WithName("small")).
				WithVolumes(computeac.MachineVolume().WithName("root").WithVolumeRef(computeac.LocalObjectReference().WithName("root")))).
			WithStatus(computeac.MachineStatus().WithEpoch(7).WithDelegatedUpToEpoch(1 << 40).WithReschedule(computeac.MachineReschedule().WithValue("b")))
		Expect(k8sClient.Apply(ctx, m, client.FieldOwner("saved"))).To(Succeed())
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "web"}, got)).To(Succeed())
		Expect(got.Status).To(Equal(computev1alpha1.MachineStatus{Reschedule: &computev1alpha1.MachineReschedule{Value: "a"}}))
	})
})
