// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("golden path", Ordered, func() {
	ctx := context.Background()
	var (
		ns *corev1.Namespace
		m  *computev1alpha1.Machine
	)

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	// small is what central's MachinePool shows for class small.
	small := func(g Gomega) computev1alpha1.MachinePoolClassStatus {
		mp := &computev1alpha1.MachinePool{}
		g.Expect(central.Get(ctx, client.ObjectKey{Name: goldenPool}, mp)).To(Succeed())
		for _, c := range mp.Status.Classes {
			if c.Name == "small" {
				return c
			}
		}
		return computev1alpha1.MachinePoolClassStatus{}
	}
	// expectInstance waits until central's instance shows what its pool copy
	// reports: the Machine's host and state, and HostScheduled and Ready True
	// at central's current generation.
	expectInstance := func(state runtimev1alpha1.InstanceState) {
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Status.Host).To(Equal(m.Status.Host))
			g.Expect(inst.Status.State).To(Equal(state))
			for _, t := range []string{runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ConditionReady} {
				c := meta.FindStatusCondition(inst.Status.Conditions, t)
				g.Expect(c).NotTo(BeNil(), t)
				g.Expect(c.Status).To(Equal(metav1.ConditionTrue), t)
				g.Expect(c.ObservedGeneration).To(Equal(inst.Generation), t)
			}
		}).Should(Succeed())
	}
	expectCapacity := func(allocatable, allocated int64) {
		Eventually(func(g Gomega) {
			g.Expect(small(g)).To(Equal(computev1alpha1.MachinePoolClassStatus{Name: "small", Allocatable: allocatable, Allocated: allocated}))
		}).Should(Succeed())
	}

	BeforeAll(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "golden-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	It("starts with the capacity of both hosts", func() {
		expectCapacity(4, 0)
	})

	It("runs a Machine with one interface and one volume on a host", func() {
		m = &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef:     computev1alpha1.LocalObjectReference{Name: "small"},
				MachinePoolSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"golden": goldenPool}},
				Interfaces: []computev1alpha1.MachineInterface{{
					Name:       "eth0",
					Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"},
				}},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "web-root"}},
				},
			},
		}
		Expect(central.Create(ctx, &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web-root"},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
				Size:           resource.MustParse("1Gi"),
			},
		})).To(Succeed())
		Expect(central.Create(ctx, m)).To(Succeed())

		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(m.Status.State).To(Equal(computev1alpha1.MachineStateRunning))
			g.Expect(m.Status.Host).To(BeElementOf("host-1", "host-2"))
			g.Expect(m.Status.Epoch).To(Equal(int64(1)))
		}).Should(Succeed())
		expectInstance(runtimev1alpha1.InstanceStateRunning)
	})

	It("reports the instance against the pool's capacity", func() {
		expectCapacity(3, 1)
	})

	It("powers the Machine off", func() {
		host := m.Status.Host
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Spec.Power = computev1alpha1.PowerOff
			g.Expect(central.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(m.Status.State).To(Equal(computev1alpha1.MachineStateStopped))
			g.Expect(m.Status.Host).To(Equal(host))
		}).Should(Succeed())
		expectInstance(runtimev1alpha1.InstanceStateStopped)
	})

	It("releases everything once the Machine is deleted", func() {
		Expect(central.Delete(ctx, m)).To(Succeed())
		By("deleting, as central's garbage collector would (envtest runs none), the instance and its grants")
		for _, obj := range []client.Object{
			&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}},
			&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.eth0"}},
			&runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.root"}},
		} {
			Expect(client.IgnoreNotFound(central.Delete(ctx, obj))).To(Succeed())
		}

		Eventually(func(g Gomega) {
			for _, h := range hosts {
				resp, err := h.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(resp.GetMachines()).To(BeEmpty(), h.name)
				g.Expect(h.network.AttachmentIDs()).To(BeEmpty(), h.name)
			}
		}).Should(Succeed())
		Eventually(pool.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(pool.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(pool.Get).WithArguments(ctx, key("web.e1.root"), &runtimev1alpha1.VolumeAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		expectCapacity(4, 0)
	})
})
