// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("an offline migration in a one-host cell", func() {
	ctx := context.Background()

	It("leaves its Machine alone and says that there is no place for it, as the only host is the one it runs on", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "one-host-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())

		By("starting a second cell, cell-b, whose only host is host-b1")
		only := startOtherCell(ctx)
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "lone"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"golden": otherCell}},
				Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}},
			},
		}
		Expect(central.Create(ctx, m)).To(Succeed())
		m = waitRunning(m, 1)
		Expect(m.Status.Host).To(Equal(only.name))

		By("asking for an offline migration")
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			got.Annotations = map[string]string{
				computev1alpha1.AnnotationMigrate:     "1",
				computev1alpha1.AnnotationMigrateMode: string(computev1alpha1.MigrationModeOffline),
			}
			g.Expect(central.Update(ctx, got)).To(Succeed())
		}).Should(Succeed())

		Eventually(func(g Gomega) {
			c, _ := migrationCondition(g, m)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse), c.Message)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRolledBack))
			g.Expect(c.Message).To(ContainSubstring("no place for the target"))
		}).WithTimeout(migrationTimeout).Should(Succeed())
		m = waitRunning(m, 1)
		Expect(m.Status.Host).To(Equal(only.name))
		Expect(past.of(Default, &runtimev1alpha1.MachineInstance{}, client.ObjectKey{Namespace: ns.Name, Name: "lone.e1"}).deleted).To(BeZero())
		Expect(past.grantsOf(client.ObjectKey{Namespace: ns.Name, Name: "lone.e2"})).To(BeEmpty(), "what only asked for a place got no grant")

		releaseMachine(m, 1, only.client, []*fakeHost{only})
	})
})
