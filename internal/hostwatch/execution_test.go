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
	vas       []*runtimev1alpha1.VolumeAttachment // of each volume, va's first
}

// newExecution makes the first execution of machine in namespace, and binds it to host,
// as the broker, the providers, the cell scheduler and the computelet do between them. The
// execution and its grants come from the cell's controllers, which the suite runs. The
// cell's admission judges every step.
//
// It has the interface eth0 and the volume data, or the volumes given and no interface.
func newExecution(ctx context.Context, namespace, machine, host string, volumes ...string) *execution {
	GinkgoHelper()
	wired := len(volumes) == 0
	if wired {
		volumes = []string{"data"}
	}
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
				corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("16Mi")}}}}}
	if wired {
		x.asg.Spec.Interfaces = []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: base + ".eth0"}}
	}
	for _, v := range volumes {
		x.asg.Spec.Volumes = append(x.asg.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: v, AttachmentName: base + "." + v})
	}
	Expect(pool.Create(ctx, x.asg)).To(Succeed())
	for _, v := range volumes {
		va := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: base + "." + v, OwnerReferences: ownedBy(x.asg),
				Labels: labels("1", runtimev1alpha1.LabelCentralUID, "c-"+v, storagev1alpha1.LabelVolumeUID, "v-"+machine+"-"+v, storagev1alpha1.LabelVolumePool, "ssd")},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: v}, InstanceName: base, InstanceUID: central,
				Volume: v, CellRef: cell, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive, Delegation: upTo,
				StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: "ssd", UID: "pool-uid"}}}
		Expect(pool.Create(ctx, va)).To(Succeed())
		va.Status.Phase = runtimev1alpha1.GrantPhaseReady
		Expect(pool.Status().Update(ctx, va)).To(Succeed())
	}
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: base + ".eth0", OwnerReferences: ownedBy(x.asg),
			Labels: labels("1", runtimev1alpha1.LabelCentralUID, "c-eth0", runtimev1alpha1.LabelProvider, "evpn")},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "tenant", InstanceName: base, InstanceUID: central, Interface: "eth0",
			CellRef: cell, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive, Delegation: upTo,
			PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"}}}
	if wired {
		Expect(pool.Create(ctx, na)).To(Succeed())
		na.Status.Phase = runtimev1alpha1.GrantPhaseReady
		Expect(pool.Status().Update(ctx, na)).To(Succeed())
	}
	x.asg.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive}
	Expect(pool.Status().Update(ctx, x.asg)).To(Succeed())

	// From here on the suite's controllers write too: they make the execution and its
	// grants, and mark a grant whose provider has no Lease. So every write reads first.
	o := metav1.ObjectMeta{Namespace: namespace, Name: name}
	x.inst = &runtimev1alpha1.MachineInstance{ObjectMeta: o}
	made := []client.Object{x.inst}
	for _, v := range volumes {
		va := &runtimev1alpha1.VolumeAttachment{ObjectMeta: o}
		va.Name = name + "." + v
		x.vas, made = append(x.vas, va), append(made, va)
	}
	x.va = x.vas[0]
	if wired {
		x.na = &runtimev1alpha1.NetworkAttachment{ObjectMeta: o}
		x.na.Name = name + ".eth0"
		made = append(made, x.na)
	}
	Eventually(func(g Gomega) {
		for _, obj := range made {
			g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
		}
	}).Should(Succeed())
	for _, va := range x.vas {
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(va), va)).To(Succeed())
			va.Status.Phase = runtimev1alpha1.GrantPhaseReady
			g.Expect(as(runtimev1alpha1.VolumePoolEnforcer("ssd")).Status().Update(ctx, va)).To(Succeed())
		}).Should(Succeed())
	}
	if !wired {
		x.bind(ctx, host)
		return x
	}
	Eventually(func(g Gomega) {
		g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(x.na), x.na)).To(Succeed())
		x.na.Status.Phase = runtimev1alpha1.GrantPhaseReady
		g.Expect(as("evpn").Status().Update(ctx, x.na)).To(Succeed())
	}).Should(Succeed())

	x.bind(ctx, host)
	Eventually(func(g Gomega) {
		g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(x.na), x.na)).To(Succeed())
		x.na.Labels[runtimev1alpha1.LabelHost], x.na.Annotations = host, testenv.HostUIDAnnotation(x.inst)
		g.Expect(pool.Update(ctx, x.na)).To(Succeed())
	}).Should(Succeed())
	Expect(cellEnv.Hold(ctx, pool, testenv.Scheme(), x.na)).To(Succeed())
	return x
}

// bind binds x to host. Its volume grants and then itself are held for it.
func (x *execution) bind(ctx context.Context, host string) {
	GinkgoHelper()
	Expect(testenv.BindReserved(ctx, pool, x.inst, host)).To(Succeed())
	for _, va := range x.vas {
		Expect(testenv.LabelVolume(ctx, pool, va, *x.inst.Spec.HostRef)).To(Succeed())
	}
	Expect(cellEnv.Hold(ctx, pool, testenv.Scheme(), x.inst)).To(Succeed())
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
