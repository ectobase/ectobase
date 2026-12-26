// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("host facts reflection", func() {
	ctx := context.Background()

	It("reflects a change of the copy's Host alone", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "broker-host-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		DeferCleanup(central.Delete, ctx, ns)
		key := client.ObjectKey{Namespace: ns.Name, Name: "web.e1"}
		createPlace(ctx, ns.Name)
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
