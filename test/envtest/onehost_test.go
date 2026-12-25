// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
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
		m := waitRunning(createMachine(ns.Name, "lone", "small", &metav1.LabelSelector{MatchLabels: map[string]string{"golden": otherCell}}), 1)
		DeferCleanup(func() { releaseMachine(m, []*fakeHost{only}) })
		Expect(m.Status.Host).To(Equal(only.name))

		By("asking for an offline migration")
		annotate(m, computev1alpha1.AnnotationMigrateMode, string(computev1alpha1.MigrationModeOffline))
		annotate(m, computev1alpha1.AnnotationMigrate, "1")

		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionMigration)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse), c.Message)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRolledBack))
			g.Expect(c.Message).To(ContainSubstring("no place for the target"))
		}).WithTimeout(migrationTimeout).Should(Succeed())
		m = waitRunning(m, 1)
		Expect(m.Status.Host).To(Equal(only.name))
		Expect(past.of(Default, &runtimev1alpha1.MachineInstance{}, assignmentKey(m)).deleted).To(BeZero())
		place := client.ObjectKey{Namespace: ns.Name, Name: fmt.Sprintf("lone.e%d", recoveredEpoch)}
		Expect(past.of(Default, &runtimev1alpha1.MachineInstance{}, place).created).NotTo(BeZero(), "central asked for a place")
		Expect(past.grantsOf(place)).To(BeEmpty(), "what only asked for a place got no grant")
	})
})
