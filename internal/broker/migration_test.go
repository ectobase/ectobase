// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("migration reflection", func() {
	ctx := context.Background()

	It("reflects a copy's migration report and drain request, and its host's capability, group and drain, and withdraws the request once the drain ends", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "broker-mig-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		DeferCleanup(central.Delete, ctx, ns)
		key := client.ObjectKey{Namespace: ns.Name, Name: "web.e1"}
		Expect(central.Create(ctx, &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"broker-test": servedCell}},
				Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}},
			},
		})).To(Succeed())
		// The broker copies an instance before its grants, and the host
		// scheduler binds it once it has them all: Bind drops an interface
		// whose grant copy is missing, which the next sync puts back.
		copied := &runtimev1alpha1.MachineInstance{}
		Eventually(pool.Get).WithArguments(ctx, client.ObjectKey{Namespace: ns.Name, Name: "web.e1.eth0"}, &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
		Expect(pool.Get(ctx, key, copied)).To(Succeed())

		By("binding the copy to a draining live-migration host of group g1, as the host scheduler would")
		host := &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{Name: ns.Name + "-h", Labels: map[string]string{
				runtimev1alpha1.LabelLiveMigration: "true", runtimev1alpha1.LabelMigrationGroup: "g1",
			}},
			Spec: runtimev1alpha1.HostSpec{Drain: true, Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi"),
			}},
		}
		Expect(pool.Create(ctx, host)).To(Succeed())
		DeferCleanup(pool.Delete, ctx, host)
		Expect(testenv.Bind(ctx, pool, copied, host.Name)).To(Succeed())
		Expect(pool.Get(ctx, key, copied)).To(Succeed())

		By("reporting a source's migration and the hostwatch's drain request on the copy")
		report := runtimeac.MachineInstance(copied.Name, ns.Name).WithUID(copied.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithMigration(runtimeac.InstanceMigrationStatus().WithTargetEndpoint("fake://t").WithPhase(runtimev1alpha1.InstanceMigrationRunning)))
		Expect(pool.Status().Apply(ctx, report, client.FieldOwner("test-computelet-migration"), client.ForceOwnership)).To(Succeed())
		asked := runtimeac.MachineInstance(copied.Name, ns.Name).WithUID(copied.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionMigrationRequested).WithStatus(metav1.ConditionTrue).
				WithReason(runtimev1alpha1.ReasonDrain).WithMessage("draining").WithObservedGeneration(copied.Generation).WithLastTransitionTime(metav1.Now())))
		Expect(pool.Status().Apply(ctx, asked, client.FieldOwner("test-hostwatch-drain"), client.ForceOwnership)).To(Succeed())

		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key, inst)).To(Succeed())
			g.Expect(inst.Status.Migration).To(Equal(&runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: "fake://t", Phase: runtimev1alpha1.InstanceMigrationRunning}))
			g.Expect(inst.Status.HostCapabilities).To(ConsistOf(runtimev1alpha1.HostCapabilityLiveMigration))
			g.Expect(inst.Status.HostMigrationGroup).To(Equal("g1"))
			g.Expect(inst.Status.HostDraining).To(BeTrue())
			g.Expect(meta.IsStatusConditionTrue(inst.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)).To(BeTrue())
		}).Should(Succeed())

		By("ending the drain: the request goes from the copy, and the host no longer drains")
		withdrawn := runtimeac.MachineInstance(copied.Name, ns.Name).WithUID(copied.UID).WithStatus(runtimeac.MachineInstanceStatus())
		Expect(pool.Status().Apply(ctx, withdrawn, client.FieldOwner("test-hostwatch-drain"), client.ForceOwnership)).To(Succeed())
		Expect(pool.Apply(ctx, runtimeac.Host(host.Name).WithSpec(runtimeac.HostSpec().WithDrain(false)),
			client.FieldOwner("test-operator"), client.ForceOwnership)).To(Succeed())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key, inst)).To(Succeed())
			g.Expect(meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)).To(BeNil())
			g.Expect(inst.Status.HostDraining).To(BeFalse())
			g.Expect(inst.Status.HostMigrationGroup).To(Equal("g1"))
		}).Should(Succeed())
	})
})

var _ = Describe("host facts reflection", func() {
	ctx := context.Background()

	It("reflects a change of the copy's Host alone", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "broker-host-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		DeferCleanup(central.Delete, ctx, ns)
		key := client.ObjectKey{Namespace: ns.Name, Name: "web.e1"}
		Expect(central.Create(ctx, &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"broker-test": servedCell}},
			},
		})).To(Succeed())
		copied := &runtimev1alpha1.MachineInstance{}
		Eventually(pool.Get).WithArguments(ctx, key, copied).Should(Succeed())

		host := &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{Name: ns.Name + "-h", Labels: map[string]string{
				runtimev1alpha1.LabelMigrationGroup: "g1",
			}},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi"),
			}},
		}
		Expect(pool.Create(ctx, host)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(pool.Delete(ctx, host)) })
		Expect(testenv.Bind(ctx, pool, copied, host.Name)).To(Succeed())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key, inst)).To(Succeed())
			g.Expect(inst.Status.HostMigrationGroup).To(Equal("g1"))
			g.Expect(inst.Status.HostDraining).To(BeFalse())
			g.Expect(inst.Status.HostCapabilities).To(BeEmpty())
			g.Expect(inst.Status.Host).To(BeEmpty(), "no computelet reported the instance")
			g.Expect(inst.Status.HostRef).To(Equal(&runtimev1alpha1.HostReference{Name: host.Name, UID: host.UID, Generation: testenv.GenerationOf(host.UID)}), "from the binding on")
		}).Should(Succeed())

		By("draining the Host, moving it to group g2 and letting it live-migrate, the copy untouched")
		Expect(pool.Get(ctx, client.ObjectKeyFromObject(host), host)).To(Succeed())
		host.Labels[runtimev1alpha1.LabelMigrationGroup] = "g2"
		host.Labels[runtimev1alpha1.LabelLiveMigration] = "true"
		host.Spec.Drain = true
		Expect(pool.Update(ctx, host)).To(Succeed())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key, inst)).To(Succeed())
			g.Expect(inst.Status.HostMigrationGroup).To(Equal("g2"))
			g.Expect(inst.Status.HostDraining).To(BeTrue())
			g.Expect(inst.Status.HostCapabilities).To(ConsistOf(runtimev1alpha1.HostCapabilityLiveMigration))
		}).Should(Succeed())

		By("reporting the Host's storage addresses, as its computelet does")
		addresses := runtimeac.Host(host.Name).WithStatus(runtimeac.HostStatus().WithAddresses("10.0.0.1", "fd00:10::1"))
		Expect(pool.Status().Apply(ctx, addresses, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key, inst)).To(Succeed())
			g.Expect(inst.Status.HostAddresses).To(Equal([]string{"10.0.0.1", "fd00:10::1"}))
		}).Should(Succeed())

		By("deleting the Host: a lost host must stay fenceable, so its addresses stay")
		Expect(pool.Delete(ctx, host)).To(Succeed())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key, inst)).To(Succeed())
			g.Expect(inst.Status.HostDraining).To(BeFalse(), "a Host that is gone drains nothing")
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key, inst)).To(Succeed())
			g.Expect(inst.Status.HostAddresses).To(Equal([]string{"10.0.0.1", "fd00:10::1"}))
			g.Expect(inst.Status.HostRef).To(Equal(&runtimev1alpha1.HostReference{Name: host.Name, UID: host.UID, Generation: testenv.GenerationOf(host.UID)}), "with the host they are of")
			g.Expect(inst.Status.HostMigrationGroup).To(Equal("g2"))
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})
})
