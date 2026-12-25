// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	// untouched checks that nothing has happened to the source so far.
	untouched := func(g Gomega) {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
		g.Expect(inst.Spec.Power).To(Equal(runtimev1alpha1.PowerOn))
		g.Expect(inst.DeletionTimestamp).To(BeNil())
	}

	It("migrates offline: finds a place first, stops the source, waits until its host let go, fences nothing, advances and boots the new epoch fresh, then succeeds", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		st := expectMigration(m, computev1alpha1.ReasonPreparing, "preparing epoch 2 on a target host (offline, live refused: class offline does not allow Live)")
		Expect(st.Mode).To(Equal(computev1alpha1.MigrationModeOffline))
		Expect(st.OfflineReason).To(Equal("live refused: class offline does not allow Live"), "Auto went offline as the class refuses Live")
		Expect(st.SourceCell).To(Equal(home.Name))
		Consistently(untouched).WithTimeout(2*time.Second).Should(Succeed(), "there is no place yet")

		By("its cell giving it one")
		place("web.e2")
		expectMigration(m, computev1alpha1.ReasonStopping, "stopping epoch 1 to move it offline to epoch 2 (live refused: class offline does not allow Live)")
		Eventually(power).WithArguments("web.e1").Should(Equal(runtimev1alpha1.PowerOff))

		By("reporting the source stopped, while its host still has the interface")
		holdGrant("web.e1.eth0")
		source("web.e1", stopped)
		expectMigration(m, computev1alpha1.ReasonStopping, "waiting for host "+host(1)+" to let go of interface eth0")
		Expect(releaseOf(Default, m)).To(And(HaveField("Epoch", int64(1)), HaveField("Reason", computev1alpha1.ReleaseReasonMigration)))
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
			next := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e2"), next)).To(Succeed())
			g.Expect(next.DeletionTimestamp).To(BeNil(), "it keeps its place")
			g.Expect(next.Spec.Reservation).NotTo(BeNil(), "nothing is granted to it while the source may have it")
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
		place("web.e2")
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
		gone("web.e2", &runtimev1alpha1.MachineInstance{})
		Consistently(still).WithTimeout(time.Second).Should(Succeed())
	})

	It("fences the released source whose host is lost before it let go, and goes on", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		place("web.e2")
		expectMigration(m, computev1alpha1.ReasonStopping, "")
		holdGrant("web.e1.eth0")
		stops("web.e1")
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

	// The cell recovers nobody now (hostwatch.Brake). Nothing is fenced, and the source
	// may still answer.
	It("keeps an attempt whose source's host is lost with too many others, and goes on once the host is back", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		place("web.e2")
		expectMigration(m, computev1alpha1.ReasonStopping, "")
		heldBack("web.e1")
		waits := func(g Gomega) {
			g.Expect(recoveryOf(g, m)).To(HaveValue(HaveField("Reason", computev1alpha1.ReasonHostsLost)))
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
			noFence(g, "web.e1")
			g.Expect(k8sClient.Get(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{})).To(Succeed())
		}
		Eventually(waits).Should(Succeed())
		Consistently(waits).WithTimeout(2 * time.Second).Should(Succeed())

		stops("web.e1")
		letGrantGo("web.e1.eth0")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		noFence(Default, "web.e1")
		reflectOnto("web.e2", reflection{host: host(2), state: runtimev1alpha1.InstanceStateRunning})
		expectMigration(m, computev1alpha1.ReasonSucceeded, "offline")
		Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
	})

	It("starts no attempt from a host that is lost with too many others", func() {
		m := newMachine("offline")
		source("web.e1")
		heldBack("web.e1")
		Eventually(func(g Gomega) {
			g.Expect(recoveryOf(g, m)).To(HaveValue(HaveField("Reason", computev1alpha1.ReasonHostsLost)))
		}).Should(Succeed())
		annotateMigrate(m, "1", nil)
		Consistently(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Migration).To(BeNil())
		}).WithTimeout(2 * time.Second).Should(Succeed())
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
		place("web.e2")
		expectMigration(m, computev1alpha1.ReasonStopping, "")
		stops("web.e1")
		Eventually(func(g Gomega) { releaseOf(g, m) }).Should(Succeed())

		annotateMigrate(m, "", nil)
		letGrantGo("web.e1.eth0")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
		reflectOnto("web.e2", reflection{host: host(2), state: runtimev1alpha1.InstanceStateRunning})
		expectMigration(m, computev1alpha1.ReasonSucceeded, "offline")
	})

	It("leaves the source alone when nothing takes the target, and says why", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		noRoom(m, 2, "cell-a")
		st := expectMigration(m, computev1alpha1.ReasonRolledBack, "no place for the target: no host has room")
		Expect(st.Unplaced.AvoidCells).To(Equal([]string{"cell-a"}))
		Consistently(func(g Gomega) {
			untouched(g)
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(2 * time.Second).Should(Succeed())
		annotateMigrate(m, "", nil)
	})

	It("moves a guest that stands still even without a place, also when the answer comes late", func() {
		m := newMachine("offline")
		source("web.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStatePaused })
		annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateMode: string(computev1alpha1.MigrationModeOffline)})
		expectMigration(m, computev1alpha1.ReasonPreparing, "")
		time.Sleep(noFitTimeout + 200*time.Millisecond)
		noRoom(m, 2, "cell-a")
		expectMigration(m, computev1alpha1.ReasonStopping, "")
		Eventually(power).WithArguments("web.e1").Should(Equal(runtimev1alpha1.PowerOff))
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
	})

	It("rolls back when the target's host is lost before the source is released", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		place("web.e2")
		toldToStop("web.e1")
		requestRecoveryOn("web.e2", host(2), address(2))
		expectMigration(m, computev1alpha1.ReasonRolledBack, "host "+host(2)+" is lost")
		Eventually(power).WithArguments("web.e1").Should(Equal(runtimev1alpha1.PowerOn))
		annotateMigrate(m, "", nil)
	})

	It("places the Machine anew when the target's host is lost after the source was released", func() {
		m := newMachine("offline")
		source("web.e1")
		holdGrant("web.e1.eth0")
		annotateMigrate(m, "1", nil)
		place("web.e2")
		stops("web.e1")
		Eventually(func(g Gomega) { releaseOf(g, m) }).Should(Succeed())
		requestRecoveryOn("web.e2", host(2), address(2))
		letGrantGo("web.e1.eth0")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(3)), "a new epoch, without a backoff") }).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e3"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
		gone("web.e2", &runtimev1alpha1.MachineInstance{})
		expectMigration(m, computev1alpha1.ReasonRolledBack, "host "+host(2)+" is lost: the Machine goes on at epoch 3, which is placed anew")
		noFence(Default, "web.e1")
		noFence(Default, "web.e2")
	})

	It("lets go of the place too when the Machine is deleted after its source was released", func() {
		m := newMachine("offline")
		source("web.e1")
		holdGrant("web.e1.eth0")
		annotateMigrate(m, "1", nil)
		place("web.e2")
		stops("web.e1")
		Eventually(func(g Gomega) { releaseOf(g, m) }).Should(Succeed())
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		letGrantGo("web.e1.eth0")
		gone("web.e2", &runtimev1alpha1.MachineInstance{})
		gone("web.e1", &runtimev1alpha1.MachineInstance{})
		gone("web", &computev1alpha1.Machine{})
	})
})

var _ = Describe("lifecycle controller: a stopped Machine", func() {
	It("migrates offline under Auto, with no live attempt", func() {
		m := newMachineNamed("off", "small", func(m *computev1alpha1.Machine) { m.Spec.Power = computev1alpha1.PowerOff })
		source("off.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStateStopped })
		annotateMigrate(m, "1", nil)
		place("off.e2")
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
		place("dead.e2")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		noFence(Default, "dead.e1")
		_, st := migrationOf(Default, m)
		Expect(st.Mode).To(Equal(computev1alpha1.MigrationModeOffline))
		Expect(st.LiveAttempts).To(BeZero())
	})
})
