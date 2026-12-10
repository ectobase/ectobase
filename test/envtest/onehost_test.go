// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("an offline migration in a one-host pool", func() {
	ctx := context.Background()

	It("ends Running on the same host: the fenced source is pruned at the advance, which frees the only host with room", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "one-host-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())

		By("starting a second pool cluster, pool-b, whose only host is host-b1")
		only := startOtherPool(ctx)
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "lone"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef:     computev1alpha1.LocalObjectReference{Name: "small"},
				MachinePoolSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"golden": otherPool}},
				Interfaces:          []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}},
			},
		}
		Expect(central.Create(ctx, m)).To(Succeed())
		m = waitRunning(m, 1)
		Expect(m.Status.Host).To(Equal(only.name))

		By("asking for an offline migration, with a host hint naming no host of the pool")
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			got.Annotations = map[string]string{
				computev1alpha1.AnnotationMigrate:     "1",
				computev1alpha1.AnnotationMigrateMode: string(computev1alpha1.MigrationModeOffline),
				computev1alpha1.AnnotationMigrateHost: "nowhere",
			}
			g.Expect(central.Update(ctx, got)).To(Succeed())
		}).Should(Succeed())

		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionMigration)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue), c.Message)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSucceeded))
			g.Expect(c.Message).To(HavePrefix("offline"))
		}).WithTimeout(recoveryTimeout).Should(Succeed())
		m = waitRunning(m, 2)
		Expect(m.Status.Host).To(Equal(only.name), "back on the only host, once the source left it")
		expectFenced(ns.Name, "lone.e1", runtimev1alpha1.FenceReasonMigration, nil, "evpn")

		releaseMachine(m, 2, only.client, []*fakeHost{only})
	})
})
