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
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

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

	It("migrates offline: stops the source, fences it for Migration, advances and boots the new epoch fresh, then succeeds", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		st := expectMigration(m, computev1alpha1.ReasonStopping, "stopping epoch 1 to move it offline to epoch 2 (live refused: class offline does not allow Live)")
		Expect(st.Mode).To(Equal(computev1alpha1.MigrationModeOffline))
		Expect(st.OfflineReason).To(Equal("live refused: class offline does not allow Live"), "Auto went offline as the class refuses Live")
		Eventually(power).WithArguments("web.e1").Should(Equal(runtimev1alpha1.PowerOff))

		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
		Expect(inst.Status.HostAddresses).To(Equal([]string{hostAddress}), "the source shows its host's addresses")

		By("reporting the source stopped")
		source("web.e1", stopped)
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonMigration))
			g.Expect(f.Spec.HostAddresses).To(BeEmpty(), "a Migration Fence never fences its live host's addresses")
			g.Expect(lifecycle.Complete(f)).To(BeTrue())
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
			_, st := migrationOf(g, m)
			g.Expect(st.Phase).To(Equal(computev1alpha1.MigrationPhaseSwitchingOver))
		}).Should(Succeed())
		Eventually(power).WithArguments("web.e2").Should(Equal(runtimev1alpha1.PowerOn), "the new epoch boots with the Machine's own power")
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound),
			"the fenced source is pruned at the advance, before the new epoch runs: its host may be the only one with room")

		reflectOnto("web.e2", reflection{host: "host-2", state: runtimev1alpha1.InstanceStateRunning})
		st = expectMigration(m, computev1alpha1.ReasonSucceeded, "offline (live refused: class offline does not allow Live): the Machine runs at epoch 2")
		Expect(st.OfflineReason).To(BeEmpty(), "the ended attempt's condition names the reason")
		Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionRecovery)).To(BeNil(), "the migration's advance changes nothing recovery reported")
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
	})

	It("fences a source that does not stop within the stop timeout anyway", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		st := expectMigration(m, computev1alpha1.ReasonStopping, "")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonMigration))
			g.Expect(f.CreationTimestamp.Time).To(BeTemporally(">=", st.StartTime.Add(stopTimeout-time.Second)))
		}).WithTimeout(stopTimeout + 10*time.Second).Should(Succeed())
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
	})

	It("rolls an offline migration back before its Fence, giving the source its power back", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		expectMigration(m, computev1alpha1.ReasonStopping, "")
		Eventually(power).WithArguments("web.e1").Should(Equal(runtimev1alpha1.PowerOff))

		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
		Eventually(power).WithArguments("web.e1").Should(Equal(runtimev1alpha1.PowerOn))
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(stopTimeout + time.Second).Should(Succeed())
	})

	It("rolls an offline migration back at once when its cell hint names no cell", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateCell: "nowhere"})
		expectMigration(m, computev1alpha1.ReasonRolledBack, "the target cell nowhere does not exist")
		annotateMigrate(m, "", nil)
	})

	It("runs forward once its Fence exists, though nothing asks for the migration any more", func() {
		network.HoldFence(key("web.e1"))
		DeferCleanup(network.ReleaseFence, key("web.e1"))
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		expectMigration(m, computev1alpha1.ReasonStopping, "")
		source("web.e1", stopped)
		Eventually(func(g Gomega) { fenceOf(g, "web.e1") }).Should(Succeed())
		expectMigration(m, computev1alpha1.ReasonStopping, "waiting for: evpn")

		annotateMigrate(m, "", nil)
		network.ReleaseFence(key("web.e1"))
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		reflectOnto("web.e2", reflection{host: "host-2", state: runtimev1alpha1.InstanceStateRunning})
		expectMigration(m, computev1alpha1.ReasonSucceeded, "offline")
	})
})

var _ = Describe("lifecycle controller: a stopped Machine", func() {
	It("migrates offline under Auto, with no live attempt", func() {
		m := newMachineNamed("off", "small", func(m *computev1alpha1.Machine) { m.Spec.Power = computev1alpha1.PowerOff })
		source("off.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStateStopped })
		annotateMigrate(m, "1", nil)
		Eventually(func(g Gomega) {
			f := fenceOf(g, "off.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonMigration))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
		// The new epoch's copy is created after the epoch advanced, by
		// another write.
		target := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("off.e2"), target).Should(Succeed())
		Expect(target.Spec.Role).To(Equal(runtimev1alpha1.RoleActive), "no live target was made")
		Expect(target.Spec.Power).To(Equal(runtimev1alpha1.PowerOff), "the new epoch keeps the Machine's power")

		reflectOnto("off.e2", reflection{host: "host-2", state: runtimev1alpha1.InstanceStateStopped})
		st := expectMigration(m, computev1alpha1.ReasonSucceeded, "offline")
		Expect(st.LiveAttempts).To(BeZero())
	})

	It("migrates a Machine whose VM terminated offline under Auto at once, without waiting for it to stop", func() {
		m := newMachineNamed("dead", "small")
		source("dead.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStateTerminated })
		annotateMigrate(m, "1", nil)
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "dead.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonMigration))
		}).WithTimeout(stopTimeout/2).Should(Succeed(), "a dead VM is stopped already: no live attempt, no stop timeout")
		_, st := migrationOf(Default, m)
		Expect(st.Mode).To(Equal(computev1alpha1.MigrationModeOffline))
		Expect(st.LiveAttempts).To(BeZero())
	})

	It("fences an offline attempt's terminated source at once, without the stop timeout", func() {
		m := newMachineNamed("gone", "offline")
		source("gone.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStateTerminated })
		annotateMigrate(m, "1", nil)
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "gone.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonMigration))
		}).WithTimeout(stopTimeout / 2).Should(Succeed())
	})
})
