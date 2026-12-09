// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A rollback after the hand-off keeps the target until the source reports
// its outcome for the endpoint it was handed (migration spec §3.8): the
// transfer may have succeeded, and the source then never runs again.
var _ = Describe("lifecycle controller: a rollback after the hand-off", func() {
	// handedOff starts a live attempt of m from epoch 1 and hands the target's
	// endpoint to the source, so the attempt is Migrating.
	handedOff := func(m *computev1alpha1.Machine, extra map[string]string) {
		source("web.e1")
		annotateMigrate(m, "1", extra)
		targetOf(m, 2)
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStatePending)
		st := expectMigration(m, computev1alpha1.ReasonMigrating, "")
		Expect(st.HandedOff).To(Equal("fake://web.e2"), "the endpoint handed off is recorded")
	}
	// targetKept checks that the target and its grants exist, none of them
	// being deleted.
	targetKept := func(g Gomega) {
		for _, obj := range []client.Object{
			&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Name: "web.e2"}},
			&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Name: "web.e2.eth0"}},
		} {
			g.Expect(k8sClient.Get(ctx, key(obj.GetName()), obj)).To(Succeed())
			g.Expect(obj.GetDeletionTimestamp()).To(BeNil(), "%s is being deleted", obj.GetName())
		}
	}
	// rolledForward waits until m switched over to epoch 2, whose target is
	// Active, and then, once it runs, Succeeded.
	rolledForward := func(m *computev1alpha1.Machine) {
		Eventually(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
			target := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e2"), target)).To(Succeed())
			g.Expect(target.Spec.Role).To(Equal(runtimev1alpha1.RoleActive))
		}).Should(Succeed())
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStateRunning)
		Eventually(func(g Gomega) {
			c, st := migrationOf(g, m)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSucceeded))
			g.Expect(c.Message).To(Equal("live: the Machine runs at epoch 2"))
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		}).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
	}

	It("rolls a cancelled attempt forward when the source then reports its transfer Succeeded", func() {
		m := newMachine("small")
		handedOff(m, nil)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning))

		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the source")
		src := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e1"), src)).To(Succeed())
			g.Expect(src.Spec.Migration == nil || src.Spec.Migration.TargetEndpoint == "").To(BeTrue(), "the endpoint is withdrawn")
		}).Should(Succeed())
		Consistently(targetKept).WithTimeout(outcomeTimeout+2*time.Second).Should(Succeed(),
			"a transfer still Running keeps the target past the outcome timeout")

		By("the source's transfer winning the race with its cancel")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded))
		rolledForward(m)
	})

	It("rolls an attempt that timed out forward when the source then reports its transfer Succeeded", func() {
		m := newMachine("small")
		handedOff(m, map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
		Eventually(func(g Gomega) {
			c, _ := migrationOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRollingBack))
			g.Expect(c.Message).To(ContainSubstring("did not finish within 12s"))
		}).WithTimeout(migrationTimeout + 10*time.Second).Should(Succeed())
		targetKept(Default)

		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded))
		rolledForward(m)
	})

	It("rolls an attempt whose target's host is lost forward when the source reports Succeeded, then recovers the new epoch", func() {
		m := newMachine("small")
		handedOff(m, nil)
		reflectOnto("web.e2", reflection{host: "host-2", migration: &runtimev1alpha1.InstanceMigrationStatus{Endpoint: "fake://web.e2"},
			conditions: []*metav1ac.ConditionApplyConfiguration{
				condition("web.e2", runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost),
			}})
		expectMigration(m, computev1alpha1.ReasonRollingBack, "the target's host host-2 is lost")
		targetKept(Default)

		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded))
		Eventually(func(g Gomega) {
			c, st := migrationOf(g, m)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSucceeded))
			g.Expect(c.Message).To(ContainSubstring("switched over to epoch 2, which is being recovered (HostLost)"))
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e2").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(epochOf(g, m)).To(Equal(int64(3)))
		}).Should(Succeed())
	})

	It("deletes the target once the source reports its migration Cancelled", func() {
		m := newMachine("small")
		handedOff(m, nil)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning))
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "")
		Consistently(targetKept).WithTimeout(2 * time.Second).Should(Succeed())

		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationCancelled))
		st := expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
		Expect(st.HandedOff).To(BeEmpty())
		Expect(k8sClient.Get(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound))
		Expect(epochOf(Default, m)).To(Equal(int64(1)))
	})

	It("deletes the target once the source shows no migration to the endpoint for the outcome timeout", func() {
		m := newMachine("small")
		handedOff(m, nil)
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "")
		Consistently(targetKept).WithTimeout(outcomeTimeout - time.Second).Should(Succeed())
		expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
		Expect(k8sClient.Get(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound))
	})

})
