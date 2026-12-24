// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("lifecycle controller: offline migration", func() {
	power := func(g Gomega, name string) runtimev1alpha1.Power {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
		return inst.Spec.Power
	}
	stopped := func(r *reflection) { r.state = runtimev1alpha1.InstanceStateStopped }

	It("migrates offline: stops the source, waits until its host let go, fences nothing, advances and boots the new epoch fresh, then succeeds", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		st := expectMigration(m, computev1alpha1.ReasonStopping, "stopping epoch 1 to move it offline to epoch 2 (live refused: class offline does not allow Live)")
		Expect(st.Mode).To(Equal(computev1alpha1.MigrationModeOffline))
		Expect(st.OfflineReason).To(Equal("live refused: class offline does not allow Live"), "Auto went offline as the class refuses Live")
		Eventually(power).WithArguments("web.e1").Should(Equal(runtimev1alpha1.PowerOff))

		By("reporting the source stopped, while its host still has the interface")
		holdGrant("web.e1.eth0")
		source("web.e1", stopped)
		expectMigration(m, computev1alpha1.ReasonStopping, "waiting for host "+host(1)+" to let go of interface eth0")
		Expect(releaseOf(Default, m)).To(And(HaveField("Epoch", int64(1)), HaveField("Reason", computev1alpha1.ReleaseReasonMigration)))
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("the host letting go")
		letGrantGo("web.e1.eth0")
		Eventually(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
			_, st := migrationOf(g, m)
			g.Expect(st.Phase).To(Equal(computev1alpha1.MigrationPhaseSwitchingOver))
		}).Should(Succeed())
		noFence(Default, "web.e1")
		Eventually(power).WithArguments("web.e2").Should(Equal(runtimev1alpha1.PowerOn), "the new epoch boots with the Machine's own power")
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound),
			"the source goes before the new epoch runs: its host may be the only one with room")

		reflectOnto("web.e2", reflection{host: host(2), state: runtimev1alpha1.InstanceStateRunning})
		st = expectMigration(m, computev1alpha1.ReasonSucceeded, "offline (live refused: class offline does not allow Live): the Machine runs at epoch 2")
		Expect(st.OfflineReason).To(BeEmpty(), "the ended attempt's condition names the reason")
		Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionRecovery)).To(BeNil(), "the migration's advance changes nothing recovery reported")
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
	})

	It("waits for its source to stop without a limit, and can be taken back until then", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		expectMigration(m, computev1alpha1.ReasonStopping, "waiting for the guest to shut down on host "+host(1))
		Eventually(power).WithArguments("web.e1").Should(Equal(runtimev1alpha1.PowerOff))
		still := func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(1)))
			g.Expect(got.Status.Release).To(BeNil())
			noFence(g, "web.e1")
		}
		Consistently(still).WithTimeout(3 * time.Second).Should(Succeed())

		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
		Eventually(power).WithArguments("web.e1").Should(Equal(runtimev1alpha1.PowerOn))
		Consistently(still).WithTimeout(time.Second).Should(Succeed())
	})

	It("fences the released source whose host is lost before it let go, and goes on", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		expectMigration(m, computev1alpha1.ReasonStopping, "")
		holdGrant("web.e1.eth0")
		source("web.e1", stopped)
		Eventually(func(g Gomega) { releaseOf(g, m) }).Should(Succeed())
		requestRecovery("web.e1")
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)), "the attempt's target")
		}).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
		reflectOnto("web.e2", reflection{host: host(2), state: runtimev1alpha1.InstanceStateRunning})
		expectMigration(m, computev1alpha1.ReasonSucceeded, "offline")
	})

	It("rolls an offline migration back at once when its cell hint names no cell", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateCell: "nowhere"})
		expectMigration(m, computev1alpha1.ReasonRolledBack, "the target cell nowhere does not exist")
		annotateMigrate(m, "", nil)
	})

	It("runs forward once released, though nothing asks for the migration any more", func() {
		m := newMachine("offline")
		source("web.e1")
		holdGrant("web.e1.eth0")
		annotateMigrate(m, "1", nil)
		expectMigration(m, computev1alpha1.ReasonStopping, "")
		source("web.e1", stopped)
		Eventually(func(g Gomega) { releaseOf(g, m) }).Should(Succeed())

		annotateMigrate(m, "", nil)
		letGrantGo("web.e1.eth0")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
		reflectOnto("web.e2", reflection{host: host(2), state: runtimev1alpha1.InstanceStateRunning})
		expectMigration(m, computev1alpha1.ReasonSucceeded, "offline")
	})
})

var _ = Describe("lifecycle controller: a stopped Machine", func() {
	It("migrates offline under Auto, with no live attempt", func() {
		m := newMachineNamed("off", "small", func(m *computev1alpha1.Machine) { m.Spec.Power = computev1alpha1.PowerOff })
		source("off.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStateStopped })
		annotateMigrate(m, "1", nil)
		Eventually(func(g Gomega) {
			noFence(g, "off.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
		// The new epoch's copy is created after the epoch advanced, by
		// another write.
		target := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("off.e2"), target).Should(Succeed())
		Expect(target.Spec.Role).To(Equal(runtimev1alpha1.RoleActive), "no live target was made")
		Expect(target.Spec.Power).To(Equal(runtimev1alpha1.PowerOff), "the new epoch keeps the Machine's power")

		reflectOnto("off.e2", reflection{host: host(2), state: runtimev1alpha1.InstanceStateStopped})
		st := expectMigration(m, computev1alpha1.ReasonSucceeded, "offline")
		Expect(st.LiveAttempts).To(BeZero())
	})

	It("moves a Machine whose VM terminated offline under Auto at once, without a live attempt", func() {
		m := newMachineNamed("dead", "small")
		source("dead.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStateTerminated })
		annotateMigrate(m, "1", nil)
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		noFence(Default, "dead.e1")
		_, st := migrationOf(Default, m)
		Expect(st.Mode).To(Equal(computev1alpha1.MigrationModeOffline))
		Expect(st.LiveAttempts).To(BeZero())
	})
})
