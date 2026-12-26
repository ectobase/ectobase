// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostwatch_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// execution is what runs a Machine on a host of the cell: the instance <machine>.e2 and
// its grants, all held for the host. asg is the copy of its assignment, <machine>.e1.
type execution struct {
	asg, inst *runtimev1alpha1.MachineInstance
	na        *runtimev1alpha1.NetworkAttachment
	va        *runtimev1alpha1.VolumeAttachment
}

// newExecution makes the first execution of machine in namespace, and binds it to host,
// as the broker, the cell's controllers, the providers and the computelet do between
// them. The cell's admission judges every step.
func newExecution(ctx context.Context, namespace, machine, host string) *execution {
	GinkgoHelper()
	as := func(enforcer string) client.Client {
		c, err := client.New(cellEnv.ProviderConfig(enforcer), client.Options{Scheme: testenv.Scheme()})
		Expect(err).NotTo(HaveOccurred())
		return c
	}
	machineRef := runtimev1alpha1.MachineReference{Name: machine, UID: types.UID("m-" + namespace + "-" + machine)}
	central := types.UID("c-" + namespace + "-" + machine) // the assignment's UID in central
	base, name := machine+".e1", machine+".e2"
	labels := func(epoch string, more ...string) map[string]string {
		l := map[string]string{runtimev1alpha1.LabelMachine: machine, runtimev1alpha1.LabelMachineUID: string(machineRef.UID), runtimev1alpha1.LabelEpoch: epoch}
		for i := 0; i < len(more); i += 2 {
			l[more[i]] = more[i+1]
		}
		return l
	}
	ownedBy := func(inst *runtimev1alpha1.MachineInstance) []metav1.OwnerReference {
		return []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true)}}
	}
	cell := &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-uid"}
	upTo := &runtimev1alpha1.EpochDelegation{UpToEpoch: 1 + runtimev1alpha1.DelegatedEpochs}

	x := &execution{asg: &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: base, Labels: labels("1", runtimev1alpha1.LabelCentralUID, string(central)),
			Finalizers: []string{runtimev1alpha1.FinalizerDelegation}},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: machineRef, Epoch: 1, Role: runtimev1alpha1.RoleAssignment, CellRef: cell, Delegation: upTo,
			Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("16Mi")}},
			Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: base + ".eth0"}},
			Volumes:    []runtimev1alpha1.InstanceVolume{{Name: "data", AttachmentName: base + ".data"}}}}}
	Expect(pool.Create(ctx, x.asg)).To(Succeed())
	va := &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: base + ".data", OwnerReferences: ownedBy(x.asg),
			Labels: labels("1", runtimev1alpha1.LabelCentralUID, "c-data", storagev1alpha1.LabelVolumeUID, "v-"+machine, storagev1alpha1.LabelVolumePool, "ssd")},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "data"}, InstanceName: base, InstanceUID: central,
			Volume: "data", CellRef: cell, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive, Delegation: upTo,
			StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: "ssd", UID: "pool-uid"}}}
	Expect(pool.Create(ctx, va)).To(Succeed())
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: base + ".eth0", OwnerReferences: ownedBy(x.asg),
			Labels: labels("1", runtimev1alpha1.LabelCentralUID, "c-eth0", runtimev1alpha1.LabelProvider, "evpn")},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "tenant", InstanceName: base, InstanceUID: central, Interface: "eth0",
			CellRef: cell, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive, Delegation: upTo,
			PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"}}}
	Expect(pool.Create(ctx, na)).To(Succeed())
	va.Status.Phase, na.Status.Phase = runtimev1alpha1.GrantPhaseReady, runtimev1alpha1.GrantPhaseReady
	Expect(pool.Status().Update(ctx, va)).To(Succeed())
	Expect(pool.Status().Update(ctx, na)).To(Succeed())
	x.asg.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive}
	Expect(pool.Status().Update(ctx, x.asg)).To(Succeed())
	x.asg.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: 2, Subjects: &runtimev1alpha1.DelegatedSubjects{
		Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: types.UID("v-" + machine), Pool: "ssd", UpToEpoch: 2}},
		Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0"}}}}}
	Expect(pool.Status().Update(ctx, x.asg)).To(Succeed())

	x.inst = &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: labels("2"), OwnerReferences: ownedBy(x.asg)},
		Spec:       *x.asg.Spec.DeepCopy()}
	x.inst.Spec.Epoch, x.inst.Spec.Role, x.inst.Spec.Delegation = 2, runtimev1alpha1.RoleExecution, nil
	x.inst.Spec.AssignmentRef = &runtimev1alpha1.AssignmentReference{Name: base, UID: central}
	x.inst.Spec.Interfaces[0].AttachmentName, x.inst.Spec.Volumes[0].AttachmentName = name+".eth0", name+".data"
	Expect(pool.Create(ctx, x.inst)).To(Succeed())
	from := func(grant types.UID) *runtimev1alpha1.GrantAssignmentReference {
		return &runtimev1alpha1.GrantAssignmentReference{Name: base, UID: central, GrantUID: grant}
	}
	x.va = &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name + ".data", OwnerReferences: ownedBy(x.inst),
			Labels:     labels("2", storagev1alpha1.LabelVolumeUID, "v-"+machine, storagev1alpha1.LabelVolumePool, "ssd"),
			Finalizers: []string{storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerDelegation}},
		Spec: *va.Spec.DeepCopy()}
	x.va.Spec.InstanceName, x.va.Spec.InstanceUID, x.va.Spec.Epoch, x.va.Spec.Delegation, x.va.Spec.AssignmentRef = name, x.inst.UID, 2, nil, from("c-data")
	Expect(pool.Create(ctx, x.va)).To(Succeed())
	x.na = &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name + ".eth0", OwnerReferences: ownedBy(x.inst),
			Labels:     labels("2", runtimev1alpha1.LabelProvider, "evpn"),
			Finalizers: []string{runtimev1alpha1.FinalizerNetworkProvider, runtimev1alpha1.FinalizerDelegation}},
		Spec: *na.Spec.DeepCopy()}
	x.na.Spec.InstanceName, x.na.Spec.InstanceUID, x.na.Spec.Epoch, x.na.Spec.Delegation, x.na.Spec.AssignmentRef = name, x.inst.UID, 2, nil, from("c-eth0")
	Expect(pool.Create(ctx, x.na)).To(Succeed())
	x.va.Status.Phase, x.na.Status.Phase = runtimev1alpha1.GrantPhaseReady, runtimev1alpha1.GrantPhaseReady
	Expect(as(runtimev1alpha1.VolumePoolEnforcer("ssd")).Status().Update(ctx, x.va)).To(Succeed())
	Expect(as("evpn").Status().Update(ctx, x.na)).To(Succeed())

	Expect(testenv.BindReserved(ctx, pool, x.inst, host)).To(Succeed())
	Expect(testenv.LabelVolume(ctx, pool, x.va, *x.inst.Spec.HostRef)).To(Succeed())
	x.na.Labels[runtimev1alpha1.LabelHost], x.na.Annotations = host, testenv.HostUIDAnnotation(x.inst)
	Expect(pool.Update(ctx, x.na)).To(Succeed())
	for _, obj := range []client.Object{x.inst, x.na} {
		Expect(cellEnv.Hold(ctx, pool, testenv.Scheme(), obj)).To(Succeed())
	}
	return x
}

// cutOff: x and its network grant stay held for a host that is gone, until the provider
// lets go of the grant, which it does under a Complete Fence of x's epoch.
func (x *execution) cutOff(ctx context.Context) {
	GinkgoHelper()
	Expect(client.IgnoreNotFound(pool.Delete(ctx, x.na))).To(Succeed())
	Consistently(func(g Gomega) {
		for _, obj := range []client.Object{x.inst, x.na} {
			live := obj.DeepCopyObject().(client.Object)
			g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(obj), live)).To(Succeed())
			g.Expect(live.GetFinalizers()).To(ContainElement(runtimev1alpha1.FinalizerComputelet), "%s: the host never let go of the interface", obj.GetName())
		}
	}).WithTimeout(time.Second).Should(Succeed())
	Eventually(func(g Gomega) {
		live := &runtimev1alpha1.NetworkAttachment{}
		g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(x.na), live)).To(Succeed())
		controllerutil.RemoveFinalizer(live, runtimev1alpha1.FinalizerNetworkProvider)
		g.Expect(pool.Update(ctx, live)).To(Succeed())
	}).Should(Succeed())
}
